package school.sorokin.order_service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderKafkaProducer.class);

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public OrderKafkaProducer(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendOrderToKafka(Order order) {
        kafkaTemplate
                .send("orders", order.orderId(), order)
                .whenComplete((result, exception) -> {

                    if (exception != null) {
                        log.error(
                                "Failed to send order to Kafka: id={}",
                                order.orderId(),
                                exception
                        );
                        return;
                    }
                    var metadata = result.getRecordMetadata();

                    log.info(
                            "Order sent to Kafka: id={}, topic={}, partition={}, offset={}",
                            order.orderId(),
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset()
                    );
                });
    }
}

