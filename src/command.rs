use std::{
    path::{Path, PathBuf},
    str::FromStr,
};

use crate::{channel::Message, context::Context, output};
use anyhow::{Result, anyhow, bail};
use iroh_blobs::ticket::BlobTicket;

const HELP: &str = r#"Help:
Write messages or commands at >> prompt.
Start with @name to send private message.

Commands:
#share <file>
Shares file for download -  sends ticket to chat for others to download

#download <ticket> [output_file]
Downloads file to output_file. If not specified, downloads to <ticket>.hash in current directory

#ticket [full]
Prints ticket for others to join

#announce <name>
Announce your name

#id
Prints your ID (public key)

#help
Prints this help

#quit
Quits program
"#;

pub enum CommandResult {
    Continue,
    Quit,
}
pub trait Executable {
    async fn execute(self, context: Context) -> Result<CommandResult, anyhow::Error>;
}
pub enum Command {
    Share {
        file: String,
    },
    Download {
        ticket: String,
        output_file: Option<String>,
    },
    Message(Message),
    PrivateMessage {
        message: Message,
        to: String,
    },
    Ticket {
        full: bool,
    },
    Announce {
        name: String,
    },
    Id,
    Quit,
    Help,
}

impl FromStr for Command {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.starts_with("#") {
            let mut parts = s.splitn(2, ' ');
            match parts.next().unwrap() {
                "#share" | "#s" => Ok(Command::Share {
                    file: parts
                        .next()
                        .ok_or_else(|| anyhow!("Missing part"))?
                        .to_string(),
                }),
                "#announce" | "#a" => Ok(Command::Announce {
                    name: parts
                        .next()
                        .ok_or_else(|| anyhow!("Missing part"))?
                        .to_string(),
                }),
                "#download" | "#d" => {
                    let params = parts.next().ok_or_else(|| anyhow!("Missing part"))?;
                    let mut parts = params.splitn(2, ' ');
                    Ok(Command::Download {
                        ticket: parts
                            .next()
                            .ok_or_else(|| anyhow!("Missing part"))?
                            .to_string(),
                        output_file: parts.next().map(|s| s.to_string()),
                    })
                }
                "#quit" | "#q" => Ok(Command::Quit),
                "#help" | "#h" => Ok(Command::Help),
                "#id" | "#i" => Ok(Command::Id),
                "#ticket" | "#t" => {
                    let typ = parts.next();
                    Ok(Command::Ticket {
                        full: typ == Some("full"),
                    })
                }
                cmd => bail!("Unknown command {cmd}"),
            }
        } else if s.starts_with("@") {
            let mut parts = s.splitn(2, ' ');
            let to = parts.next().unwrap();
            let to = to[1..].to_string();
            if to.is_empty() {
                bail!("Missing name part of private message");
            }
            let text = parts
                .next()
                .ok_or_else(|| anyhow!("Missing message text"))?
                .to_string();
            Ok(Command::PrivateMessage {
                message: Message::new_message(text),
                to,
            })
        } else {
            Ok(Command::Message(Message::new_message(s)))
        }
    }
}

impl Executable for Command {
    async fn execute(self, context: Context) -> Result<CommandResult, anyhow::Error> {
        match self {
            Command::Share { file } => {
                tokio::spawn(async move {
                    if let Err(err) = share_file(&context, file).await {
                        output!(context, "!! Error sharing file: {err}")
                    }
                });
            }
            Command::Download {
                ticket,
                output_file,
            } => {
                tokio::spawn(async move {
                    if let Err(err) = download_ticket(&context, ticket, output_file).await {
                        output!(context, "!! Error downloading file: {err}")
                    }
                });
            }
            Command::Message(msg) => {
                if let Err(err) = send_message(&context, msg).await {
                    output!(context, "!! Error sending message: {err}")
                }
            }
            Command::PrivateMessage { message, to } => {
                if let Err(err) = send_private_message(&context, message, to).await {
                    output!(context, "!! Error sending private message: {err}")
                }
            }
            Command::Quit => {
                output!(context, "!! Goodbye\n");
                return Ok(CommandResult::Quit);
            }
            Command::Help => {
                output!(context, "{HELP}");
            }

            Command::Ticket { full } => {
                print_ticket(&context, full).await;
            }
            Command::Announce { name } => {
                send_intro(&context, name).await;
            }
            Command::Id => {
                output!(context, "!! ID: {}", context.endpoint().id());
            }
        };
        Ok(CommandResult::Continue)
    }
}

async fn send_intro(context: &Context, name: String) {
    context.send_message(Message::new_intro(name)).await
}

async fn print_ticket(context: &Context, full: bool) {
    let ticket = context.ticket(full);
    output!(context, "!! Ticket {}", ticket);
}

async fn send_private_message(context: &Context, msg: Message, to: String) -> Result<()> {
    match context.peers().find_by_name(&to) {
        Some(remote_id) => {
            let data: Vec<u8> = msg.sign_and_encode(context.endpoint().secret_key())?;
            context.whisper().send(remote_id, &data).await?;
        }
        None => {
            output!(context, "!! Peer {} - it's address not available", to);
        }
    }
    Ok(())
}

async fn send_message(context: &Context, msg: Message) -> Result<()> {
    let data: Vec<u8> = msg.sign_and_encode(context.endpoint().secret_key())?;
    context.send_gossip(data).await?;
    Ok(())
}

async fn share_file(context: &Context, file: String) -> Result<()> {
    let tag = context
        .store()
        .add_path(std::path::absolute(&file)?)
        .await?;
    let ticket = BlobTicket::new(context.endpoint().id().into(), tag.hash, tag.format);
    let ticket = ticket.to_string();
    output!(context, "!! Ticket for {}: {}", file, ticket);
    let file_name = Path::new(&file)
        .file_name()
        .ok_or_else(|| anyhow!("Wrong file name"))?
        .to_str()
        .ok_or_else(|| anyhow!("File name is not UTF-8"))?;
    let msg = Message::new_message(format!("Sharing {file_name} with ticket {ticket}"));
    context.send_message(msg).await;
    output!(context, "!! File {file} was shared");
    Ok(())
}

async fn download_ticket(
    context: &Context,
    ticket: String,
    output_file: Option<String>,
) -> Result<()> {
    let ticket: BlobTicket = ticket.parse()?;
    let output_file = output_file.map(PathBuf::from).unwrap_or_else(|| {
        context
            .data_dir()
            .join("downloads")
            .join(ticket.hash().to_string())
    });
    let output_file = std::path::absolute(output_file)?;

    let downloader = context.downloader();
    downloader
        .download(ticket.hash(), Some(ticket.addr().id))
        .await?;
    context
        .store()
        .blobs()
        .export(ticket.hash(), &output_file)
        .await?;
    output!(context, "!! Downloaded to {}", output_file.display());
    Ok(())
}
