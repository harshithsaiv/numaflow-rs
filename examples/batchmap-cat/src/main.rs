use numaflow::batchmap;
use numaflow::batchmap::{BatchResponse, Datum, Message};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    batchmap::Server::new(Cat).start().await
}

struct Cat;

#[tonic::async_trait]
impl batchmap::BatchMapper for Cat {
    async fn batchmap(&self, mut input: tokio::sync::mpsc::Receiver<Datum>) -> Vec<BatchResponse> {
        let mut responses: Vec<BatchResponse> = Vec::new();
        while let Some(datum) = input.recv().await {
            let mut response = BatchResponse::from_id(datum.id);
            response.append(Message::new(datum.value).with_keys(datum.keys.clone()));
            responses.push(response);
        }
        responses
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;
    use numaflow::batchmap::BatchMapper;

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
    async fn test_cat_single_message() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        
        let datum = create_datum("test-id-1", b"hello numaflow".to_vec(), vec!["key1".to_string()]);
        tx.send(datum).await.unwrap();
        drop(tx); 

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].id, "test-id-1");
        assert_eq!(responses[0].message.len(), 1);
        assert_eq!(responses[0].message[0].value, b"hello numaflow");
        assert_eq!(responses[0].message[0].keys, Some(vec!["key1".to_string()]));
    }

    #[tokio::test]
    async fn test_cat_multiple_messages() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        for i in 0..5 {
            let datum = create_datum(
                &format!("test-id-{}", i),
                format!("message-{}", i).into_bytes(),
                vec![format!("key-{}", i)],
            );
            tx.send(datum).await.unwrap();
        }
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 5);
        for (i, response) in responses.iter().enumerate() {
            assert_eq!(response.id, format!("test-id-{}", i));
            assert_eq!(response.message.len(), 1);
            assert_eq!(
                response.message[0].value,
                format!("message-{}", i).into_bytes()
            );
            assert_eq!(
                response.message[0].keys,
                Some(vec![format!("key-{}", i)]),
            );
        }
    }

    #[tokio::test]
    async fn test_cat_empty_input() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);
        drop(tx);
        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 0);
    }

    #[tokio::test]
    async fn test_cat_preserves_multiple_keys() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        let datum = create_datum(
            "test-id",
            b"test".to_vec(),
            vec!["key1".to_string(), "key2".to_string(), "key3".to_string()],
        );
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].message[0].keys,
            Some(vec!["key1".to_string(), "key2".to_string(), "key3".to_string()])
        );
    }

    #[tokio::test]
    async fn test_cat_empty_value() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        let datum = create_datum("test-id", vec![], vec!["key1".to_string()]);
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].message[0].value, Vec::<u8>::new());
    }

    #[tokio::test]
    async fn test_cat_no_keys() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        let datum = create_datum("test-id", b"test value".to_vec(), vec![]);
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].message[0].keys, Some(vec![]));
    }

    #[tokio::test]
    async fn test_cat_large_batch() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(100);

        for i in 0..100 {
            let datum = create_datum(
                &format!("id-{}", i),
                format!("data-{}", i).into_bytes(),
                vec![format!("key-{}", i)],
            );
            tx.send(datum).await.unwrap();
        }
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 100);
        assert_eq!(responses[0].id, "id-0");
        assert_eq!(responses[99].id, "id-99");
    }

    #[tokio::test]
    async fn test_cat_binary_data() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);
        let binary_data = vec![0xFF, 0xFE, 0xFD, 0x00, 0x01, 0x02];
        let datum = create_datum("test-id", binary_data.clone(), vec!["key1".to_string()]);
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].message[0].value, binary_data
        );
    }

    #[tokio::test]
    async fn test_cat_special_characters_in_keys() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        let special_keys = vec![
            "key/with/slash".to_string(),
            "key-with-dash".to_string(),
            "key.with.dot".to_string(),
            "key@with@at".to_string(),
        ];
        let datum = create_datum("test-id", b"test".to_vec(), special_keys.clone());
        tx.send(datum).await.unwrap();
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].message[0].keys, Some(special_keys)
        );
    }

    #[tokio::test]
    async fn test_cat_maintains_order() {
        let cat = Cat;
        let (tx, rx) = mpsc::channel(10);

        
        let ids = vec!["third", "first", "second", "fifth", "fourth"];
        for id in &ids {
            let datum = create_datum(id, b"test".to_vec(), vec!["key".to_string()]);
            tx.send(datum).await.unwrap();
        }
        drop(tx);

        let responses = cat.batchmap(rx).await;

        assert_eq!(responses.len(), 5);
        for (i, response) in responses.iter().enumerate() {
            assert_eq!(
                response.id, ids[i]
            );
        }
    }
}