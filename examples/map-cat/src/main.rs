use numaflow::map;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    map::Server::new(Cat).start().await
}

struct Cat;

#[tonic::async_trait]
impl map::Mapper for Cat {
    async fn map(&self, input: map::MapRequest) -> Vec<map::Message> {
        vec![map::Message::new(input.value).with_keys(input.keys.clone())]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use numaflow::map::{MapRequest, Mapper};

    fn create_request(value: Vec<u8>, keys: Vec<String>) -> MapRequest {
        MapRequest {
            keys,
            value,
            watermark: std::time::SystemTime::now().into(),
            eventtime: std::time::SystemTime::now().into(),
            headers: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_map_single_message() {
        let cat = Cat;

        let request = create_request(b"hello numaflow".to_vec(), vec!["key1".to_string()]);

        let messages = cat.map(request).await;

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].value, b"hello numaflow");
        assert_eq!(messages[0].keys, Some(vec!["key1".to_string()]));
    }

    #[tokio::test]
    async fn test_cat_preserves_multiple_keys() {
        let cat = Cat;
        let request = create_request(
            b"data".to_vec(),
            vec!["key1".to_string(), "key2".to_string(), "key3".to_string()],
        );

        let messages = cat.map(request).await;

        assert_eq!(messages.len(), 1);
        assert_eq!(
            messages[0].keys,
            Some(vec![
                "key1".to_string(),
                "key2".to_string(),
                "key3".to_string()
            ])
        );
    }

    #[tokio::test]
    async fn test_cat_empty_value() {
        let cat = Cat;
        let request = create_request(vec![], vec!["key1".to_string()]);

        let messages = cat.map(request).await;

        assert_eq!(messages.len(), 1);
        assert_eq!(
            messages[0].value,
            Vec::<u8>::new(),
            "Should handle empty value"
        );
    }
}
