use reqwest::Error;
use futures::future::join_all;
use tokio::sync::Semaphore; // New import
use std::sync::Arc; // Needed to share the semaphore between tasks

#[tokio::main]
async fn main() -> Result<(), Error> {
    // This would be your millions of domains, perhaps read from a file
    let domains = vec![
        "https://www.rust-lang.org",
        "doc.rust-lang.org",
        "https://not-a-real-domain-123.com",
        "example.com",
        "google.com",
        // ...and so on
    ];

    // Set the concurrency limit
    const CONCURRENCY_LIMIT: usize = 100;
    let semaphore = Arc::new(Semaphore::new(CONCURRENCY_LIMIT));

    let mut tasks = Vec::new();

    for domain in domains {
        let domain_clone = domain.to_string();
        let semaphore_clone = Arc::clone(&semaphore);

        let task = tokio::task::spawn(async move {
            // Acquire a permit before starting the request
            let _permit = semaphore_clone.acquire().await.unwrap();

            let result = check_domain_status(&domain_clone).await;
            (domain_clone, result)
        });
        tasks.push(task);
    }

    let results = join_all(tasks).await;

    for result in results {
        // Your result processing logic
        let (domain, check_result) = result.unwrap();

        match check_result {
            Ok(is_online) => {
                if is_online {
                    println!("{} is ONLINE.", domain);
                } else {
                    println!("{} is OFFLINE.", domain);
                }
            }
            Err(e) => {
                println!("Error checking {}: {}", domain, e);
            }
        }
    }

    Ok(())
}

async fn check_domain_status(domain: &str) -> Result<bool, Error> {
    // ... (This function is unchanged)
    let url = if domain.starts_with("http://") || domain.starts_with("https://") {
        domain.to_string()
    } else {
        format!("https://{}", domain)
    };
    reqwest::get(&url)
        .await
        .map(|_| true)
        .or_else(|e| {
            if e.is_connect() || e.is_timeout() {
                Ok(false)
            } else {
                Err(e)
            }
        })
}