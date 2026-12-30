//! Prints the audio file and the analysis file of every track that matches a text.

use rbsqlx::Database;
use std::env;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args: Vec<String> = env::args().skip(1).collect();
  let [database, text] = args.as_slice() else {
    anyhow::bail!("usage: lookup <master.db> <title or file name>");
  };
  let database = PathBuf::from(database);
  let share_dir = database.with_file_name("share");

  let tracks = Database::connect_read_only(&database).await?.find_files(text).await?;
  for track in tracks {
    let analysis = track.analysis_path(&share_dir).unwrap_or_default();
    println!("{}\t{}", track.FolderPath.unwrap_or_default(), analysis.display());
  }
  Ok(())
}
