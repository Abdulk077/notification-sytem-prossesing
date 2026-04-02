import { Kafka } from "kafkajs";
import { randomUUID } from "crypto";
const kafka = new Kafka({
  clientId: "mock-producer",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer({
  idempotent: true,
});

const users = ["usr_001", "usr_002", "usr_003", "usr_004", "usr_005"];
const posts = ["post_001", "post_002", "post_003", "post_004", "post_005"];

function randomItem(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

async function publishLikeEvent() {
  const likedTo = randomItem(users);
  const likedBy = randomItem(users.filter((u) => u !== likedTo));

  const event = {
    event_id: randomUUID(),
    event_type: "like",
    version: "1.0",
    timestamp: new Date().toISOString(),
    post_id: randomItem(posts),
    liked_by: likedBy,
    liked_to: likedTo,
  };

  await producer.send({
    topic: "social_likes",
    messages: [{ key: likedTo, value: JSON.stringify(event) }],
  });
}

async function run() {
  await producer.connect();
  console.log("Producer connected, sending 1 million events...");

  const TOTAL = 1_000_000;
  let sent = 0;
  const startTime = Date.now();

  for (let i = 0; i < TOTAL; i++) {
    await publishLikeEvent();
    sent++;

    if (sent % 10_000 === 0) {
      const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
      console.log(`Sent ${sent.toLocaleString()} / 1,000,000 (${elapsed}s)`);
    }
  }

  const totalTime = ((Date.now() - startTime) / 1000).toFixed(1);
  console.log(`Done! 1,000,000 events sent in ${totalTime}s`);

  await producer.disconnect();
}

run().catch(console.error);
