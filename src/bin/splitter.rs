use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, BufRead, Write};

fn main() -> io::Result<()> {
    let file_path = "domains.txt";
    let output_dir = "domains_split";
    const LINES_PER_FILE: usize = 100_000;

    // Bikin folder output_dir kalau belum ada
    fs::create_dir_all(output_dir)?;

    // Buka file domain utama
    let file = File::open(file_path)?;
    let reader = BufReader::new(file);

    let mut line_count = 0;
    let mut file_number = 1;
    let mut current_file_writer: Option<BufWriter<File>> = None;

    for line_result in reader.lines() {
        let line = line_result?;

        // Bikin file baru kalau belum ada atau sudah mencapai batas baris
        if line_count % LINES_PER_FILE == 0 {
            let filename = format!("{}/domains_part_{}.txt", output_dir, file_number);
            println!("Membuat file baru: {}", filename);
            let new_file = OpenOptions::new()
                .create(true)
                .write(true)
                .open(&filename)?;
            current_file_writer = Some(BufWriter::new(new_file));
            file_number += 1;
        }

        // Tulis barisnya ke file yang aktif
        if let Some(ref mut writer) = current_file_writer {
            writer.write_all(line.as_bytes())?;
            writer.write_all(b"\n")?;
        }

        line_count += 1;
    }

    println!("Selesai membagi file. Total baris: {}", line_count);

    Ok(())
}