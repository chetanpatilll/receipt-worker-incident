'use strict';

const crypto = require('node:crypto');

class Message {
  constructor(messageId, receiptHandle, body, receiveCount) {
    this.messageId = messageId;
    this.receiptHandle = receiptHandle;
    this.body = body;
    this.receiveCount = receiveCount;
  }
}

/** Wraps an AWS SDK v3 SQSClient. Used in production only. */
class SqsQueue {
  constructor(client, commands, queueUrl, waitSeconds = 20) {
    this.client = client;
    this.commands = commands;
    this.queueUrl = queueUrl;
    this.waitSeconds = waitSeconds;
  }

  async receive(maxMessages = 1) {
    const resp = await this.client.send(new this.commands.ReceiveMessageCommand({
      QueueUrl: this.queueUrl,
      MaxNumberOfMessages: maxMessages,
      WaitTimeSeconds: this.waitSeconds,
      AttributeNames: ['ApproximateReceiveCount'],
    }));
    return (resp.Messages || []).map((m) => new Message(
      m.MessageId, m.ReceiptHandle, m.Body,
      Number((m.Attributes || {}).ApproximateReceiveCount || '1')));
  }

  async delete(receiptHandle) {
    await this.client.send(new this.commands.DeleteMessageCommand({
      QueueUrl: this.queueUrl, ReceiptHandle: receiptHandle,
    }));
  }

  async changeVisibility(receiptHandle, timeoutSeconds) {
    await this.client.send(new this.commands.ChangeMessageVisibilityCommand({
      QueueUrl: this.queueUrl, ReceiptHandle: receiptHandle, VisibilityTimeout: Math.floor(timeoutSeconds),
    }));
  }
}

/** A clock that only moves when told to. Seconds. */
class ManualClock {
  constructor(start = 1000000) {
    this.t = start;
  }

  now() {
    return this.t;
  }

  advance(seconds) {
    this.t += seconds;
  }
}

const realClock = { now: () => Date.now() / 1000 };

/** Behaves like an SQS standard queue: visibility timeout, receive count, redrive to a DLQ. */
class InMemoryQueue {
  constructor({ visibilityTimeout = 300, maxReceiveCount = 3, clock = realClock } = {}) {
    this.visibilityTimeout = visibilityTimeout;
    this.maxReceiveCount = maxReceiveCount;
    this.clock = clock;
    this.deadLetters = [];
    this.deleted = [];
    this.messages = [];
    this.handleSeq = 0;
  }

  send(body, messageId) {
    const id = messageId || crypto.randomUUID();
    this.messages.push({ messageId: id, body, receiveCount: 0, visibleAt: this.clock.now(), handle: null });
    return id;
  }

  async receive(maxMessages = 1) {
    const now = this.clock.now();
    const out = [];
    for (const m of [...this.messages]) {
      if (out.length >= maxMessages) break;
      if (m.visibleAt > now) continue;
      if (m.receiveCount >= this.maxReceiveCount) {
        this.deadLetters.push(m);
        this.messages.splice(this.messages.indexOf(m), 1);
        continue;
      }
      m.receiveCount += 1;
      m.handle = 'rh-' + (++this.handleSeq);
      m.visibleAt = now + this.visibilityTimeout;
      out.push(new Message(m.messageId, m.handle, m.body, m.receiveCount));
    }
    return out;
  }

  async delete(receiptHandle) {
    const i = this.messages.findIndex((m) => m.handle === receiptHandle);
    if (i >= 0) {
      this.deleted.push(this.messages[i].messageId);
      this.messages.splice(i, 1);
    }
  }

  async changeVisibility(receiptHandle, timeoutSeconds) {
    const m = this.messages.find((x) => x.handle === receiptHandle);
    if (m) m.visibleAt = this.clock.now() + timeoutSeconds;
  }

  pending() {
    return this.messages.length;
  }

  visible() {
    const now = this.clock.now();
    return this.messages.filter((m) => m.visibleAt <= now).length;
  }
}

module.exports = { Message, SqsQueue, InMemoryQueue, ManualClock };
