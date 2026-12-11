//! Appending result rows to the raw CSV files that runs keep.

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

/// Open `path` for appending rows under `header`, writing the header if
/// the file is new or empty.
///
/// Raw result files are kept as they are, so a file that starts with
/// another header (one written before a column was added) is appended
/// to all the same. The caller is told, and new columns only ever go at
/// the end, so the old columns still line up.
pub fn open_for_append(path: &Path, header: &str) -> Result<File, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let existing = match File::open(path) {
        Ok(f) => {
            let mut first = String::new();
            BufReader::new(f)
                .read_line(&mut first)
                .map_err(|e| e.to_string())?;
            Some(first.trim_end().to_owned())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.to_string()),
    };
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    match existing.as_deref() {
        None | Some("") => writeln!(file, "{header}").map_err(|e| e.to_string())?,
        Some(first) if first == header => {}
        Some(_) => eprintln!(
            "warning: {} starts with an older header; the row appended now has these columns: {header}",
            path.display()
        ),
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("ds-csvout-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir.join("sub").join("rows.csv")
    }

    #[test]
    fn a_new_file_gets_the_header_once() {
        let path = fresh("new");
        for row in ["1,2", "3,4"] {
            let mut f = open_for_append(&path, "a,b").unwrap();
            writeln!(f, "{row}").unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "a,b\n1,2\n3,4\n");
    }

    #[test]
    fn a_file_with_an_older_header_is_appended_to_unchanged() {
        let path = fresh("old");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "a,b\n1,2\n").unwrap();
        let mut f = open_for_append(&path, "a,b,c").unwrap();
        writeln!(f, "3,4,5").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "a,b\n1,2\n3,4,5\n",
            "nothing already written is touched"
        );
    }
}
