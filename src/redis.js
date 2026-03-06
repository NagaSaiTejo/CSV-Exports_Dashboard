const Redis = require('ioredis');
require('dotenv').config();

const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';

// Main client for general Redis operations (though we mostly use Pub/Sub)
const redisClient = new Redis(redisUrl);

// Publisher client for the worker to publish events
const redisPublisher = new Redis(redisUrl);

// Define a function to create a new subscriber client when needed
const createSubscriber = () => {
    return new Redis(redisUrl);
};

redisClient.on('error', (err) => console.error('Redis Client Error', err));
redisPublisher.on('error', (err) => console.error('Redis Publisher Error', err));

module.exports = {
    redisClient,
    redisPublisher,
    createSubscriber
};
