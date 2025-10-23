use numaflow::batchmap;
use numaflow::batchmap::{BatchResponse, Datum, Message};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    batchmap::Server::new(Flatmap).start().await
}

struct Flatmap;

#[tonic::async_trait]
impl batchmap::BatchMapper for Flatmap {
    async fn batchmap(&self, mut input: tokio::sync::mpsc::Receiver<Datum>) -> Vec<BatchResponse> {
        let mut responses: Vec<BatchResponse> = Vec::new();
        while let Some(datum) = input.recv().await {
            let mut response = BatchResponse::from_id(datum.id);

            // Convert Vec<u8> to String, using from_utf8_lossy to ignore errors
            let s = String::from_utf8_lossy(&datum.value);

            // Split the string by ","
            let parts: Vec<&str> = s.split(',').collect();

            // return the resulting parts as a Vec<Message>
            for part in parts {
                response.append(Message::new(Vec::from(part)).with_keys(datum.keys.clone()));
            }
            responses.push(response);
        }
        responses
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use numaflow::batchmap::BatchMapper;
    use tokio::sync::mpsc;

    fn create_datum(id: &str, value: Vec<u8>, keys: Vec<String>) -> Datum {
        Datum {
            id: id.to_string(),
            keys,
            value,
            watermark: std::time::SystemTime::now().into(),
            event_time: std::time::SystemTime::now().into(),
            headers: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_flatmap_single_message() {
        let flatmap = Flatmap;
        let (tx, rx) = mpsc::channel(10);

        // Single value without comma
        let datum = create_datum("test-id-1", b"hello".to_vec(), vec!["key1".to_string()]);
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = flatmap.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].id, "test-id-1");
        assert_eq!(responses[0].message.len(), 1);
        assert_eq!(responses[0].message[0].value, b"hello");
        assert_eq!(responses[0].message[0].keys, Some(vec!["key1".to_string()]));
    }

    #[tokio::test]
    async fn test_flatmap_multiple_messages() {
        let flatmap = Flatmap;
        let (tx, rx) = mpsc::channel(10);

        let datum = create_datum(
            "test-id-1",
            b"part1,part2,part3".to_vec(),
            vec!["keyA".to_string()],
        );
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = flatmap.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].id, "test-id-1");
        assert_eq!(responses[0].message.len(), 3);
        assert_eq!(responses[0].message[0].value, b"part1");
        assert_eq!(responses[0].message[1].value, b"part2");
        assert_eq!(responses[0].message[2].value, b"part3");

        // Verify all messages have the same keys
        for msg in &responses[0].message {
            assert_eq!(msg.keys, Some(vec!["keyA".to_string()]));
        }
    }

    #[tokio::test]
    async fn test_flatmap_empty_input() {
        let flatmap = Flatmap;
        let (tx, rx) = mpsc::channel(10);
        drop(tx);
        let responses = flatmap.batchmap(rx).await;
        assert_eq!(
            responses.len(),
            0,
            "Should have no responses for empty input"
        );
    }
}
