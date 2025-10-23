use numaflow::mapstream;
use numaflow::mapstream::Message;
use tokio::sync::mpsc::Sender;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    mapstream::Server::new(Cat).start().await
}

struct Cat;

#[tonic::async_trait]
impl mapstream::MapStreamer for Cat {
    async fn map_stream(&self, input: mapstream::MapStreamRequest, tx: Sender<Message>) {
        let payload_str = String::from_utf8(input.value).unwrap_or_default();
        let splits: Vec<&str> = payload_str.split(',').collect();

        for split in splits {
            let message = Message::new(split.as_bytes().to_vec())
                .with_keys(input.keys.clone())
                .with_tags(vec![]);
            if tx.send(message).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use numaflow::mapstream::MapStreamRequest;
    use numaflow::mapstream::MapStreamer;
    use tokio::sync::mpsc;

    fn create_request(value: Vec<u8>, keys: Vec<String>) -> MapStreamRequest {
        MapStreamRequest {
            keys,
            value,
            watermark: std::time::SystemTime::now().into(),
            eventtime: std::time::SystemTime::now().into(),
            headers: Default::default(),
        }
    }

    async fn collect_messages(mut rx: mpsc::Receiver<Message>) -> Vec<Message> {
        let mut messages = Vec::new();
        while let Some(msg) = rx.recv().await {
            messages.push(msg);
        }
        messages
    }

    #[tokio::test]
    async fn test_mapstream_single_value() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);
        let request = create_request(b"numaflow-rs".to_vec(), vec!["key1".to_string()]);
        cat.map_stream(request, tx).await;

        let message = collect_messages(rx).await;
        assert_eq!(message.len(), 1);
        assert_eq!(message[0].value, b"numaflow-rs");
        assert_eq!(message[0].keys, Some(vec!["key1".to_string()]));
        assert_eq!(message[0].tags, Some(vec![]));
    }

    #[tokio::test]
    async fn test_mapstream_multiple_values() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);
        let request = create_request(b"cat1,cat2,cat3".to_vec(), vec!["keyA".to_string()]);
        cat.map_stream(request, tx).await;

        let messages = collect_messages(rx).await;
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0].value, b"cat1");
        assert_eq!(messages[1].value, b"cat2");
        assert_eq!(messages[2].value, b"cat3");
        for msg in &messages {
            assert!(msg.keys == Some(vec!["keyA".to_string()]));
            assert!(msg.tags == Some(vec![]));
        }
    }

    #[tokio::test]
    async fn test_mapstream_empty_value() {
        let cat = Cat;
        let request = create_request(b"".to_vec(), vec!["key1".to_string()]);
        let (tx, rx) = mpsc::channel(10);

        cat.map_stream(request, tx).await;
        let messages = collect_messages(rx).await;
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].value, b"");
        assert_eq!(messages[0].keys, Some(vec!["key1".to_string()]));
        assert_eq!(messages[0].tags, Some(vec![]));
    }
}
