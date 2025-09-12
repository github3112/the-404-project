use reqwest::Error;
use futures::future::join_all;
use tokio::sync::Semaphore;
use std::sync::Arc;
use tokio::fs::{self, File};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt};
use std::collections::HashSet;
use std::time::Duration;
use regex::Regex;
use url::Url;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let split_dir = "domains_split";
    let log_path = "log.txt";
    let github_log_path = "github.txt";
    let discovered_log_path = "discovered.txt"; // New file
    let html_dir = "html";

    if let Err(e) = fs::create_dir_all(html_dir).await {
        eprintln!("Gagal bikin folder HTML: {}", e);
        return Err(e.into());
    }

    let mut processed_domains = HashSet::new();
    if let Ok(file) = File::open(log_path).await {
        let mut reader = io::BufReader::new(file);
        let mut line = String::new();
        while reader.read_line(&mut line).await? != 0 {
            processed_domains.insert(line.trim().to_string());
            line.clear();
        }
    }
    
    let mut log_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .await?;
    
    let mut github_log_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(github_log_path)
        .await?;

    let mut discovered_log_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(discovered_log_path)
        .await?;

    const CONCURRENCY_LIMIT: usize = 50;
    const BATCH_SIZE: usize = 500;
    let semaphore = Arc::new(Semaphore::new(CONCURRENCY_LIMIT));
    
    let client = Arc::new(reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?);

    let mut entries = fs::read_dir(split_dir).await?;

    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        
        if path.is_file() {
            println!("Memproses file: {:?}", path);

            let file = File::open(&path).await?;
            let reader = io::BufReader::new(file);
            let mut lines = reader.lines();
            
            let mut domain_batch = Vec::with_capacity(BATCH_SIZE);
            let mut batch_count = 0;

            while let Ok(Some(line)) = lines.next_line().await {
                let domain = line.trim().to_string();
                if domain.is_empty() || processed_domains.contains(&domain) {
                    continue;
                }
                domain_batch.push(domain);
                
                if domain_batch.len() >= BATCH_SIZE {
                    batch_count += 1;
                    println!("  > Memulai batch {}...", batch_count);
                    
                    let mut batch_tasks = Vec::new();
                    for domain_to_check in domain_batch.drain(..) {
                        let semaphore_clone = Arc::clone(&semaphore);
                        let html_dir_clone = html_dir.to_string();
                        let domain_clone = domain_to_check.clone();
                        let client_clone = Arc::clone(&client);

                        let task = tokio::task::spawn(async move {
                            let _permit = semaphore_clone.acquire().await.unwrap();
                            let result = get_response_and_headers(&client_clone, &domain_clone).await;
                            (domain_clone, result, html_dir_clone)
                        });
                        batch_tasks.push(task);
                    }
                    
                    let results = join_all(batch_tasks).await;
                    for result in results {
                        let (domain, check_result, _html_dir) = result.unwrap();
                        if let Err(e) = log_file.write_all(format!("{}\n", domain).as_bytes()).await {
                            eprintln!("Gagal menulis ke log untuk {}: {}", domain, e);
                        }
                        match check_result {
                            Ok((body, headers)) => {
                                // Add discovered domains
                                let discovered = discover_domains(&body, &domain);
                                for d in discovered {
                                    if let Err(e) = discovered_log_file.write_all(format!("{}\n", d).as_bytes()).await {
                                        eprintln!("Gagal menulis ke log discovered.txt untuk {}: {}", d, e);
                                    }
                                }

                                let mut is_github = false;
                                for (_key, value) in headers.iter() {
                                    if let Ok(s) = value.to_str() {
                                        if s.to_lowercase().contains("github.com") {
                                            is_github = true;
                                            break;
                                        }
                                    }
                                }
                                
                                if is_github {
                                    println!("Github ditemukan untuk: {}", domain);
                                    if let Err(e) = github_log_file.write_all(format!("{}\n", domain).as_bytes()).await {
                                        eprintln!("Gagal menulis ke log github.txt untuk {}: {}", domain, e);
                                    }
                                }
                                
                                // if body.to_lowercase().contains("404") || body.to_lowercase().contains("not found") {
                                //     println!("SOFT 404 ditemukan untuk: {}", domain);
                                //     let filename = format!("{}/{}.html", html_dir, domain.replace("/", "_"));
                                //     if let Err(e) = fs::write(&filename, &body).await {
                                //         eprintln!("Gagal menyimpan file untuk {}: {}", domain, e);
                                //     }
                                // } else {
                                //     println!("OK page untuk: {}", domain);
                                // }
                            }
                            Err(e) => {
                                eprintln!("Error untuk {}: {}", domain, e);
                            }
                        }
                    }
                }
            }
            
            if !domain_batch.is_empty() {
                batch_count += 1;
                println!("  > Memproses batch terakhir (batch {}) dengan {} domain...", batch_count, domain_batch.len());
                let mut batch_tasks = Vec::new();
                for domain_to_check in domain_batch.drain(..) {
                    let semaphore_clone = Arc::clone(&semaphore);
                    let html_dir_clone = html_dir.to_string();
                    let domain_clone = domain_to_check.clone();
                    let client_clone = Arc::clone(&client);
                    
                    let task = tokio::task::spawn(async move {
                        let _permit = semaphore_clone.acquire().await.unwrap();
                        let result = get_response_and_headers(&client_clone, &domain_clone).await;
                        (domain_clone, result, html_dir_clone)
                    });
                    batch_tasks.push(task);
                }
                let results = join_all(batch_tasks).await;
                for result in results {
                    let (domain, check_result, html_dir) = result.unwrap();
                    if let Err(e) = log_file.write_all(format!("{}\n", domain).as_bytes()).await {
                        eprintln!("Gagal menulis ke log untuk {}: {}", domain, e);
                    }
                    match check_result {
                        Ok((body, headers)) => {
                            let discovered = discover_domains(&body, &domain);
                            for d in discovered {
                                if let Err(e) = discovered_log_file.write_all(format!("{}\n", d).as_bytes()).await {
                                    eprintln!("Gagal menulis ke log discovered.txt untuk {}: {}", d, e);
                                }
                            }
                            let mut is_github = false;
                            for (_key, value) in headers.iter() {
                                if let Ok(s) = value.to_str() {
                                    if s.to_lowercase().contains("github.com") {
                                        is_github = true;
                                        break;
                                    }
                                }
                            }
                            if is_github {
                                println!("Github ditemukan untuk: {}", domain);
                                if let Err(e) = github_log_file.write_all(format!("{}\n", domain).as_bytes()).await {
                                    eprintln!("Gagal menulis ke log github.txt untuk {}: {}", domain, e);
                                }
                            }
                            if body.to_lowercase().contains("404") || body.to_lowercase().contains("not found") {
                                println!("SOFT 404 ditemukan untuk: {}", domain);
                                let filename = format!("{}/{}.html", html_dir, domain.replace("/", "_"));
                                if let Err(e) = fs::write(&filename, &body).await {
                                    eprintln!("Gagal menyimpan file untuk {}: {}", domain, e);
                                }
                            } else {
                                println!("OK page untuk: {}", domain);
                            }
                        }
                        Err(e) => {
                            eprintln!("Error untuk {}: {}", domain, e);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

async fn get_response_and_headers(client: &reqwest::Client, domain: &str) -> Result<(String, reqwest::header::HeaderMap), Error> {
    let url = if domain.starts_with("http://") || domain.starts_with("https://") {
        domain.to_string()
    } else {
        format!("http://{}/404.html", domain)
    };
    let response = client.get(&url).send().await?;
    let headers = response.headers().clone();
    let body = response.text().await?;
    Ok((body, headers))
}

fn discover_domains(html_body: &str, base_domain: &str) -> HashSet<String> {
    let mut discovered_domains = HashSet::new();
    let re = Regex::new(r#"href="([^"]+)""#).unwrap();

    for cap in re.captures_iter(html_body) {
        if let Some(url_str) = cap.get(1) {
            if let Ok(url) = Url::parse(url_str.as_str()) {
                if let Some(host) = url.host_str() {
                    let domain = host.to_lowercase();
                    if domain != base_domain.to_lowercase() {
                        discovered_domains.insert(domain);
                    }
                }
            }
        }
    }
    discovered_domains
}