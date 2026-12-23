[![Stand With Ukraine](https://raw.githubusercontent.com/vshymanskyy/StandWithUkraine/main/badges/StandWithUkraine.svg)](https://stand-with-ukraine.pp.ua)
[![Russian Warship Go Fuck Yourself](https://raw.githubusercontent.com/vshymanskyy/StandWithUkraine/main/badges/RussianWarship.svg)](https://stand-with-ukraine.pp.ua)

# About GoThink

GoThink is a RethinkDB backup tool, that allows you to back up all or preselected data and restore it.

This application was built with a focus on speed, friendliness, and functionality.

In the future, we want to add support for importing backups created with python driver, server migration (copy command), and more compression methods to choose from.

# Information for people using python driver

GoThink only implements the DUMP and RESTORE commands from the official python driver. It just does it faster and more efficiently.

There is one thing GoThink doesn't have: TLS certificates support. We plan to add it in the future.

We will be happy if you use our tool instead of the official python driver :)

# Requirements

- RethinkDB 2.4. Exporting from RethinkDB 2.3 works too.
- Windows 10 or Windows Server 2016, macOS 13, or Linux with kernel 3.2, or anything newer.
- Free space in the temporary directory for all the exported data, uncompressed. Set `TMPDIR` (`TMP` on Windows) to use another directory.
- Backups made by GoThink 1.0.4 or newer. GoThink 1.0.5 and older cannot import backups made by 1.1.0.
- Go 1.26 or newer, only to build from source.

# Installation

### Method 1 - download prebuilt binary

- Download the latest binary from [releases page](https://github.com/BOOMfinity/GoThink/releases). Choose from multiple OSs and architectures.

### Method 2 - build from source

- Download [Go](https://go.dev/dl/) 1.26 or newer. Go 1.21 and newer can also download the required version by itself.
- Run `go install github.com/BOOMfinity/GoThink/cmd/gothink@latest` command

The binary will be installed automatically if Go bin directory is in the PATH.
If it is not, add `export PATH=$PATH:$HOME/go/bin` to `$HOME/.bashrc` (for bash). If you are on Windows, well... ¯\_(ツ)_/¯.

# Usage

Run `gothink help` for information about available commands. It's pretty straightforward.

# Benchmarks

GoThink against its previous version and `rethinkdb-dump` and `rethinkdb-restore` from the official python driver, on 1,000,000 documents in two tables with secondary indexes:

|             | GoThink 1.1.0 | GoThink 1.0.5 | Python driver | 1.1.0 against Python |
|-------------|--------------:|--------------:|--------------:|----------------------|
| Export      |         2.7 s |         2.7 s |        15.6 s | **5.8x faster**      |
| Import      |        43.2 s |        43.3 s |        69.0 s | **1.6x faster**      |
| Backup size |       18.0 MB |       18.1 MB |       11.8 MB | 1.5x larger          |

Times are the median of at least 3 runs with default settings. Every import went to a new, empty server and restored all the documents. Differences between the two GoThink versions are smaller than those between runs.

    GoThink: v1.1.0 and v1.0.5, both built with the same Go
    Python driver: v2.4.10.post1, Python 3.13.5
    RethinkDB: v2.4.1
    Golang: v1.27.1
    CPU: 8(16) × AMD Ryzen 7 5700X3D
    RAM: 32GB DDR4 3200MHz (24GB for WSL)
    Drive: 2TB Kingston KC3000 NVME
    OS: Debian 13 on WSL 2, Linux 6.18.58.1

# FAQ

### I have a problem! I want to request feature!

Just create the issue and describe your request. We will look at it.

### Can I create a PR?

Of course, you can. We will check it and decide what to do. However, if you're going to do something big, create an issue first to make sure no one else is already working on the same thing.

### Do you have Discord server?

Yes, we have! Enjoy!

[![Discord Widget](https://discordapp.com/api/guilds/1036320104486547466/widget.png?style=banner4)](https://labs.boomfinity.xyz)
