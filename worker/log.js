'use strict';

const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 };

function quote(value) {
  const text = String(value);
  if (text === '' || /[ ="]/.test(text)) return '"' + text.replace(/"/g, '\\"') + '"';
  return text;
}

function threshold() {
  const name = (process.env.LOG_LEVEL || 'info').toLowerCase();
  return LEVELS[name] || LEVELS.info;
}

let sink = (line) => process.stdout.write(line + '\n');

function setSink(fn) {
  sink = fn;
}

class Logger {
  constructor(name = 'receipt-worker', context = {}) {
    this.name = name;
    this.context = context;
  }

  child(context) {
    return new Logger(this.name, { ...this.context, ...context });
  }

  log(level, msg, fields = {}, err) {
    if (LEVELS[level] < threshold()) return;
    const parts = ['ts=' + new Date().toISOString(), 'level=' + level, 'logger=' + this.name, 'msg=' + quote(msg)];
    for (const [key, value] of Object.entries({ ...fields, ...this.context })) {
      if (value !== undefined && value !== null) parts.push(key + '=' + quote(value));
    }
    let line = parts.join(' ');
    if (err && err.stack) line += '\n' + err.stack;
    sink(line);
  }

  debug(msg, fields) { this.log('debug', msg, fields); }
  info(msg, fields) { this.log('info', msg, fields); }
  warn(msg, fields) { this.log('warn', msg, fields); }
  error(msg, fields, err) { this.log('error', msg, fields, err); }
}

function getLogger(name, context) {
  return new Logger(name, context);
}

module.exports = { getLogger, setSink, Logger };
