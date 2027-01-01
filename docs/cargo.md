# Kontiner Cargo

[Kontiner Cargo](https://github.com/savana-id/kontiner-cargo) deploys the applications of customers from GitHub. `kt setup cargo` installs it as the system Box `plugin-kontiner-cargo` (operators only), with its own PostgreSQL, and serves it over HTTPS through Traefik.

## Install

Set up [Traefik](networking.md#installing-traefik) first. You also need:

- **A token for the image,** which is private: a *classic* token of GitHub with only `read:packages`. Save it in a file. It is also stored in the cluster, which pulls the image with it, so do not use a token that can do more.
- **A directory with the settings:** one file for each, with its name, as the [guide of Kontiner Cargo](https://github.com/savana-id/kontiner-cargo/blob/main/install/README.md) says. Put the private key of the GitHub App there as `github.pem`.

Then, with an operator identity:

```sh
kt setup cargo --host cargo.example.com --settings settings --username GITHUB-USER --token-file token
```

The command adds these files to the directory if they are missing:

| File | Value |
|---|---|
| `KONTINER_CARGO_DATABASE_URL` | The address of the database, with a new random password |
| `KONTINER_CARGO_KONTINER_URL` | The API of Kontiner: `--master-url`, or the context's server |
| `KONTINER_CARGO_URL` | `https://HOST`, if the settings have a Harbor |
| `KONTINER_CARGO_GITHUB_PRIVATE_KEY_FILE` | Where `github.pem` is, if there is one |

**Keep the directory in a safe place.** It has passwords, and the cluster never gives the settings back.

At the end the command says what is left to do: a real certificate for the host, the first key for the API, and backups.

| Flag | Meaning |
|---|---|
| `--host` | Host name. Needed for the first install |
| `--settings` | Directory with the settings. Needed for the first install |
| `--username`, `--token-file` | User and token that read the image. `-` reads the token from stdin |
| `--version` | Release to install, such as `v0.2.0` (default: the newest) |
| `--image` | Another repository, for example with your own copy of the image |
| `--master-url` | API address that instances can reach, if the context's server is loopback |
| `--volume` | Volume with the database, for example a restored one |
| `--print` | Print the manifest and change nothing |

## Run it again

It is safe to run again, always with the token, which reads the releases:

- **To update,** run `kt setup cargo --username GITHUB-USER --token-file token`. The host, the settings, and the volume stay. An older release than the one that runs is refused, because it does not know the tables of the database.
- **To change a setting,** change its file, and pass `--settings` too. All files are sent, so keep the directory complete.
- **To replace the token,** pass the new one.

The Box is that of the release, so other changes that you made to it by hand are lost.

Kontiner Cargo acts on the cluster as `cargo`, with the role `platform`: it controls every tenant, but not the nodes and system Boxes. The master issues the certificate straight into the Box's Secret `kontiner`; the command never sees the key. A run replaces it if it expires within 60 days, was revoked, or is not from here. It is valid for a year, so run the command at least every 10 months.
