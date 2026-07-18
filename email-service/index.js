import kafka from "kafkajs";

const kafkaClient = new kafka.Kafka({
  clientId: "email-service",
  brokers: ["localhost:9094"],
});

const consumer = kafkaClient.consumer({ groupId: "email-service" });
const producer = kafkaClient.producer();

const run = async () => {
    try {
        await consumer.connect();
        await producer.connect();
        await consumer.subscribe({ topic: "order-successful", fromBeginning: true });
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = message.value.toString();
                const {orderId, userId} = JSON.parse(value);
                
                await producer.send({
                    topic: "email-successful",
                    messages: [{ value: JSON.stringify({ userId, orderId }) }]
                });
            }
        });
        
    } catch (error) {
        console.error("Error connecting to Kafka:", error);
    }
}

run();
