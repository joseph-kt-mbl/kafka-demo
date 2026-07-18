import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "kafka-demo",
  brokers: [
    "localhost:9094",
    "localhost:9097",
    "localhost:9099",
  ],
});

const admin = kafka.admin();

async function run() {
  await admin.connect();

  await admin.createTopics({
    waitForLeaders: true,
    topics: [
      {
        topic: "payment-successful",
        numPartitions: 6,
        replicationFactor: 3,
      },
      {
        topic: "order-successful",
        numPartitions: 6,
        replicationFactor: 3,
      },
      {
        topic: "email-successful",
        numPartitions: 6,
        replicationFactor: 3,
      },
    ],
  });

  console.log("Topics created.");

  await admin.disconnect();
}

run().catch(console.error);