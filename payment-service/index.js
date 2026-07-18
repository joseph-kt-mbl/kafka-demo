import express from "express";
import cors from "cors";
import kafka from "kafkajs";


const app = express();
const PORT = 8000;

app.use(cors());
app.use(express.json());    



const kafkaClient = new kafka.Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094"],
});

const producer = kafkaClient.producer();
const connectToKafka = async () => {
    try {
        await producer.connect();
        console.log("Connected to Kafka successfully");
    } catch (error) {
        console.error("Error connecting to Kafka:", error);
    }
}

app.post("/payment", async (req, res) => {
  const { cart } = req.body;
  // ASSUME THAT WE GET THE COOKIE AND DECRYPT THE USER ID
  const userId = "123";

  // TODO:PAYMENT

  // KAFKA
    await producer.send({
        topic: "payment-successful",
        messages: [{ value: JSON.stringify({ userId, cart }) }]
    });




  res.status(200).json({ message: "Payment successful", userId, cart });
});



app.use((err,req, res, next) => {
    console.error(err.stack);
    res.status(500).send("Something went wrong!");
});

app.listen(PORT, () => {
    connectToKafka();
    console.log(`Payment service is running on port ${PORT}`);
});