use anyhow::{Context as _, Result, bail};
use clap::Parser;
use futures_lite::StreamExt as _;
use iroh::{EndpointAddr, protocol::Router};
use iroh_blobs::BlobsProtocol;
use iroh_gossip::{
    Gossip,
    api::{Event, GossipReceiver, GossipSender},
};
use tokio::{fs, sync::mpsc};
use tracing::{debug, error};

use crate::{
    channel::{Message, MessageBody, MessageEnvelope, Ticket},
    command::{Command, Executable},
    config::{Args, CliCommand},
    context::Context,
    whisper::WhisperMessage,
};

mod channel;
mod command;
mod config;
mod context;
mod whisper;

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    args.init_logging();

    let (topic, endpoints) = match args.command {
        CliCommand::Start => {
            let topic = args.load_topic().await?;
            let endpoints: Vec<EndpointAddr> = vec![];

            (topic, endpoints)
        }
        CliCommand::Join { ref ticket } => {
            let ticket: Ticket = ticket.parse().context("Invalid ticket")?;
            (ticket.topic, ticket.endpoints)
        }
    };
    let (output_sender, output_receiver) = mpsc::channel(8);
    let (input_sender, input_receiver) = mpsc::channel::<Command>(1);
    let (whisper_sender, whisper_receiver) = mpsc::channel(64);
    let (gossip_sender, gossip_receiver) = mpsc::channel(64);
    let context = Context::new(
        &args,
        topic,
        endpoints,
        output_sender,
        input_sender,
        whisper_sender,
        gossip_sender,
    )
    .await?;

    run(
        context,
        output_receiver,
        input_receiver,
        whisper_receiver,
        gossip_receiver,
    )
    .await?;
    Ok(())
}

async fn run(
    context: Context,
    output_receiver: mpsc::Receiver<String>,
    mut input_receiver: mpsc::Receiver<Command>,
    whisper_receiver: mpsc::Receiver<WhisperMessage>,
    gossip_receiver: mpsc::Receiver<Vec<u8>>,
) -> Result<()> {
    let endpoint = context.endpoint();

    // Blobs config

    let blobs = BlobsProtocol::new(context.store(), None);

    // Gossip config
    let gossip = Gossip::builder().spawn(endpoint.clone());

    let router = Router::builder(endpoint.clone())
        .accept(iroh_gossip::ALPN, gossip.clone())
        .accept(iroh_blobs::ALPN, blobs)
        .accept(whisper::ALPN, context.whisper().clone())
        .spawn();

    let (sender, receiver) = start_chat(&context, gossip).await?;
    tokio::spawn(gossip_loop(sender, gossip_receiver));
    tokio::spawn(message_loop(receiver, whisper_receiver, context.clone()));

    start_io(&context, output_receiver)?;

    while let Some(cmd) = input_receiver.recv().await {
        match cmd.execute(context.clone()).await {
            Ok(command::CommandResult::Quit) => break,
            Err(err) => debug!("Error executing command: {err}"), // continue
            _ => (),
        }
    }
    router.shutdown().await?;
    Ok(())
}

fn start_io(
    context: &Context,
    output_receiver: mpsc::Receiver<String>,
) -> Result<(), anyhow::Error> {
    let mut line_reader = rustyline::DefaultEditor::new()?;
    let printer: Box<dyn rustyline::ExternalPrinter + Send> =
        Box::new(line_reader.create_external_printer()?);
    std::thread::spawn(move || output_loop(output_receiver, printer));
    let input_sender = context.input_sender();
    std::thread::spawn(move || input_loop(input_sender, line_reader));
    Ok(())
}

async fn start_chat(
    context: &Context,
    gossip: Gossip,
) -> Result<(iroh_gossip::api::GossipSender, GossipReceiver), anyhow::Error> {
    let topic = *context.topic_id();
    let topic_endpoints = context.topic_endpoints();
    let endpoint = context.endpoint();
    let ticket = Ticket {
        topic: topic,
        endpoints: vec![endpoint.id().into()],
    };
    let ticket = ticket.to_string();
    println!("Ticket: \n{}", ticket);

    if topic_endpoints.is_empty() {
        fs::write(context.data_dir().join("chat_ticket.txt"), ticket).await?;
        println!("Waiting somebody joins our channel")
    } else {
        println!("Waiting to join channel")
    }
    let endpoint_ids: Vec<_> = topic_endpoints.iter().map(|ep| ep.id).collect();
    let (sender, receiver) = gossip
        .subscribe_and_join(topic, endpoint_ids)
        .await?
        .split();
    println!("Connected - start chat below - write #help for help");
    println!("------------------------------------");
    let data: Vec<u8> =
        Message::new_intro(context.identity().into()).sign_and_encode(endpoint.secret_key())?;
    sender.broadcast(data.into()).await?;
    Ok((sender, receiver))
}

async fn process_gossip(event: Event, context: &Context) -> Result<()> {
    let directory = context.peers();
    match event {
        Event::Received(msg) => {
            let (from, message) = MessageEnvelope::decode_and_verify(&msg.content)?;
            match message.body {
                MessageBody::Message { text } => {
                    let name = directory.friendly_name(&from);
                    output!(context, "<< {}: {}", name, text);
                }
                MessageBody::Intro { name } => {
                    let existing = directory.add_peer(from, name.clone());
                    let short_id = from.fmt_short();
                    if let Some(old_name) = existing {
                        if *old_name != name {
                            output!(
                                context,
                                "<< User {} changed name from {} to {}",
                                short_id,
                                old_name,
                                name
                            );
                        }
                    } else {
                        output!(context, "<< User {} joined with name {}", short_id, name);
                    }
                }
            }
        }
        Event::NeighborUp(id) => {
            output!(
                context,
                "<< New user {} just joined our neighborhood",
                id.fmt_short()
            );
            let intro = Message::new_intro(context.identity().into());
            context.send_message(intro).await;
        }
        Event::NeighborDown(id) => {
            let name = directory.friendly_name(&id);
            output!(context, "<< User {} just left out neighborhood", name);
        }
        Event::Lagged => {
            output!(context, "!! Lagged - some messages were lost");
        }
    }
    Ok(())
}

async fn process_whisper(event: WhisperMessage, context: &Context) -> Result<()> {
    let (from, message) = MessageEnvelope::decode_and_verify(&event.data)?;
    if event.from != from {
        bail!("Whisper from wrong user - connection remote_id different from message sender id");
    }
    match message.body {
        MessageBody::Message { text } => {
            let name = context.peers().friendly_name(&from);
            output!(context, "<< PRIVATE {}: {}", name, text);
        }
        _ => debug!("Ignoring non-message whispers"),
    }
    Ok(())
}

async fn gossip_loop(sender: GossipSender, mut receiver: mpsc::Receiver<Vec<u8>>) -> Result<()> {
    while let Some(data) = receiver.recv().await {
        sender.broadcast(data.into()).await?;
    }
    Ok(())
}
async fn message_loop(
    mut receiver: GossipReceiver,
    mut whisper_receiver: mpsc::Receiver<WhisperMessage>,
    context: Context,
) -> Result<()> {
    loop {
        tokio::select! {
            gossip_event = receiver.next() => {
                match gossip_event {
                    Some(Ok(event)) => {process_gossip(event, &context)
                    .await
                    .inspect_err(|e| error!("Failed to process gossip {e}"))
                    .ok();},
                    Some(Err(e)) => {error!("Failed to receive gossip: {e}");
                    break},
                    None => {debug!("Gossip stream closed, leaving message loop"); break},
                }
            }
            whisper_event = whisper_receiver.recv() => {
                match whisper_event {
                    Some(event) => {process_whisper(event, &context)
                    .await
                    .inspect_err(|e| error!("Failed to process whisper {e}"))
                    .ok();},
                    None => { debug!("Whisper channel closed, leaving message loop"); break},
                }
            }
        }
    }
    Ok(())
}

fn output_loop(
    mut output_receiver: mpsc::Receiver<String>,
    mut printer: Box<dyn rustyline::ExternalPrinter>,
) {
    while let Some(msg) = output_receiver.blocking_recv() {
        printer
            .print(msg)
            .inspect_err(|e| error!("Output error: {e}"))
            .ok();
    }
}

fn input_loop(sender: mpsc::Sender<Command>, mut rl: rustyline::DefaultEditor) -> Result<()> {
    use rustyline::error::ReadlineError;

    loop {
        let readline = rl.readline(">> ");
        match readline {
            Ok(line) => {
                rl.add_history_entry(line.as_str())?;
                let text = line.trim_end().to_string();
                if !text.is_empty() {
                    let parsed: Result<Command, _> = text.parse();
                    match parsed {
                        Ok(cmd) => {
                            let is_end = matches!(cmd, Command::Quit);
                            sender.blocking_send(cmd)?;
                            if is_end {
                                break;
                            }
                        }
                        Err(e) => println!("!! Invalid command {text}, error: {e}"),
                    }
                }
            }
            Err(ReadlineError::Interrupted) => {
                println!("!! CTRL-C");
                sender.blocking_send(Command::Quit)?;
                break;
            }
            Err(ReadlineError::Eof) => {
                println!("CTRL-D");
                sender.blocking_send(Command::Quit)?;
                break;
            }
            Err(err) => {
                println!("!! Input error: {:?}", err);
                sender.blocking_send(Command::Quit)?;
                break;
            }
        }
    }
    Ok(())
}
