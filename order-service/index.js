import kafka from "kafkajs";

const kafkaClient = new kafka.Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094"],
});

const producer = kafkaClient.producer();
const consumer = kafkaClient.consumer({ groupId: "order-service" });

const run = async () => {
    try {
        await consumer.connect();
        await producer.connect();
        await consumer.subscribe({ topic: "payment-successful", fromBeginning: true });
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = message.value.toString();
                const {userId, cart} = JSON.parse(value);
                const orderId = Math.floor(Math.random() * 1000000); // Simulate order ID generation

                await producer.send({
                    topic: "order-successful",
                    messages: [{ value: JSON.stringify({ orderId, userId}) }]
                });
                
            }
        });
        
    } catch (error) {
        console.error("Error connecting to Kafka:", error);
    }
}

run();
