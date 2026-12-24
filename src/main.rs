#[tokio::main]
async fn main() {
    solvebridge::run().await;
    std::process::exit(0); // Returning would wait for the next line of stdin.
}
