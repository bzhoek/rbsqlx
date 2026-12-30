//! Prints the audio file and the analysis folder of every track that matches a text.

use rbsqlx::Database;
use std::env;
use std::path::{Path, PathBuf};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args: Vec<String> = env::args().skip(1).collect();
  let [database, text] = args.as_slice() else {
    anyhow::bail!("usage: lookup <master.db> <title or file name>");
  };
  let database = PathBuf::from(database);
  let share_dir = database.with_file_name("share");

  let tracks = Database::connect_read_only(&database).await?.find_files(text).await?;
  for (index, track) in tracks.iter().enumerate() {
    if index > 0 {
      println!();
    }
    println!("{}", track.FolderPath.as_deref().unwrap_or("(no audio file)"));
    match track.analysis_path(&share_dir).as_deref().and_then(Path::parent) {
      Some(folder) => println!("{}", folder.display()),
      None => println!("(not analysed)"),
    }
  }
  Ok(())
}
