import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094"], // Changed from 178.18.0.3:9094
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order  -service" }); // Changed from producer to consumer

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: "payment-successfull",
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value); // Changed from JSON.stringify to JSON.parse

        // todo: Create order on DB

        const dummyOrderId = "2313242";
        console.log(`Order by ${userId}`);

        await producer.send({
          topic: "order-successfull",
          messages: [
            { value: JSON.stringify({ userId, orderId: dummyOrderId }) },
          ],
        });
      },
    });
  } catch (error) {
    console.log(error);
  }
};

run();
