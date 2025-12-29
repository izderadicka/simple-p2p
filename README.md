# simple-p2p

Toy project to learn basic of [iroh](https://github.com/n0-computer/iroh) p2p communication library. Combines few protocols -   iroh-gossip (for chat), iroh-blob (for file sharing) and custom very simple protocol for sending direct messages to peer.

Feel like 80ties terminal app for chat :-). 

## How to use

Install by cloning and compiling or `cargo install`. 

First run `spp -i your-name start` - will start chat and wait for somebody to join. Will print ticket to join, copy it.

Then run second program `spp -i other-name join <ticket>` with ticket you copied before.  

Both programs should connect and you can chat and send files - use `#help` command in program to learn more or run with `--help` to learn more.

## What iroh provides 
Iroh provides:
- end-to-end (peer-to-peer) encryption with QUIC+TLS
- peer discovery (various possibilities)
- hole punching for peer behind NAT/Firewall
- great and supportive community of p2p/networking experts

Iroh is easy to starts with, well design library, I'm quite impressed. 

## License
MIT and Apache2