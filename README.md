# Use encrypted SQLite database with sqlx

## Find the files of a track

Prints the audio file and `ANLZ0000.DAT` of every track with the text in its title or file name,
separated by a tab. Opens the database read-only. Run it from this directory, so it finds `.env`.

```
cargo run --bin lookup -- ~/Library/Pioneer/rekordbox/master.db friction
```

## Encryption

Requires `libsqlite3-sys` with `bundled-sqlcipher` feature. https://github.com/launchbadge/sqlx/pull/2014

NOTE: the key must be passed as SQL 'quoted', otherwise you get

```
error returned from database: (code: 1) unrecognized token: "..."
```
