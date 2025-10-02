use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    signal,
    sync::broadcast,
};

use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() {
    let subscriber = tracing_subscriber::FmtSubscriber::new();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
    let (tx, _) = broadcast::channel(10);
    let token = CancellationToken::new();
    let cancel_token = token.clone();
    tokio::spawn({
        async move {
            match signal::ctrl_c().await {
                Ok(()) => {
                    tracing::warn!("Shutdown tasks");
                    cancel_token.cancel();
                }
                Err(_) => {}
            }
        }
    });

    loop {
        let tx = tx.clone();
        let token = token.clone();
        let mut rx = tx.subscribe();
        let (mut socket, address) = listener.accept().await.unwrap();

        tokio::spawn(async move {
            tracing::info!("Spawning new task");
            let (stream_reader, mut stream_writer) = socket.split();
            let mut message = String::new();
            let mut reader = BufReader::new(stream_reader);
            loop {
                tokio::select! {
                    result = reader.read_line(&mut message) => {
                        tracing::info!("Recv'd message: {}", &message);
                        if result.unwrap() == 0 {
                            break;
                        }
                        tracing::info!("Transmitted message over channel: {}", &message);
                        tx.send((message.clone(), address)).unwrap();
                        message.clear();
                    }
                    result = rx.recv() => {
                        let (received_message, sender_address) = result.unwrap();
                        if address != sender_address {
                            tracing::info!("Received message from channel: {}", &received_message);
                            stream_writer.write_all(received_message.as_bytes()).await.unwrap();
                        }
                    }
                    _ = token.cancelled() => {
                        tracing::info!("Doing task cleanup");
                        return;
                    }
                }
            }
        });
    }
}

async fn spawn_connection(socket: TcpStream) {}
