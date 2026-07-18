import kafka from "kafkajs";

const kafkaClient = new kafka.Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094"],
});

const consumer = kafkaClient.consumer({ groupId: "analytic-service" });

const run = async () => {
    try {
        await consumer.connect();
        await consumer.subscribe({ topics: ["payment-successful", "order-successful", "email-successful"],
             fromBeginning: true });
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = message.value.toString();
                
                if (topic === "payment-successful") {
                    const {userId, cart} = JSON.parse(value);
                    const total = cart.reduce((acc, item) => acc + item.price , 0);
                    console.log(`Analytic Service: User ${userId} made a payment of $${total.toFixed(2)}`);
                } else if (topic === "order-successful") {
                    const {userId, cart} = JSON.parse(value);
                    console.log(`Analytic Service: Order placed for User ${userId} with cart items:`, cart);
                } else if (topic === "email-successful") {
                    const {userId, orderId} = JSON.parse(value);
                    console.log(`Analytic Service: Email sent to User ${userId} for order ${orderId}`);
                }
            }
        });
        
    } catch (error) {
        console.error("Error connecting to Kafka:", error);
    }
}

run();
