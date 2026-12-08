const assert = require('node:assert/strict');
const {EventEmitter} = require('node:events');
const Module = require('node:module');

const mqtt = new EventEmitter();
mqtt.connected = true;
mqtt.subscribe = (topic, options, callback) => {
  assert.equal(topic, 'bot/saida');
  callback(null);
};
const incoming = [];
mqtt.publish = (topic, payload) => incoming.push([topic, JSON.parse(payload)]);
const outgoing = [];
const peer = new EventEmitter();
peer.info = {wid: {_serialized:'551234567890@c.us'}};
peer.getContactLidAndPhone = async () => [{lid:'12345@lid'}];
peer.sendMessage = async (to, message) => outgoing.push([to, message]);
peer.initialize = async () => { mqtt.emit('connect'); peer.emit('ready'); };
const load = Module._load;
Module._load = function (id, ...args) {
  if (id === 'mqtt') return {connect: () => mqtt};
  if (id === 'qrcode-terminal') return {};
  if (id === 'whatsapp-web.js') return {Client: class {constructor() {return peer;}}, LocalAuth: class {}};
  return load.call(this,id,...args);
};
process.env.WA_SELF = '1';
process.env.OPERATOR = 'demo';
require('../bot/bot.js');
Module._load = load;
setImmediate(() => {
  const base = {id:{id:'msg-1'},fromMe:true,to:'12345@lid',type:'chat',body:'!quarto /status'};
  peer.emit('message_create', {...base, fromMe:false});
  peer.emit('message_create', {...base, to:'99999@lid'});
  peer.emit('message_create', {...base, body:'Guardião: uma resposta'});
  assert.deepEqual(incoming, []);
  peer.emit('message_create', base);
  assert.deepEqual(incoming, [['bot/entrada', {id:'msg-1',sender:'demo',text:'/status'}]]);
  const payload = Buffer.from(JSON.stringify({kind:'alert',text:'Temperatura alta'}));
  mqtt.emit('message', 'bot/saida', payload, {retain:true});
  mqtt.emit('message', 'bot/saida', payload, {retain:false});
  setImmediate(() => {
    assert.deepEqual(outgoing, [['551234567890@c.us','Guardião: Temperatura alta']]);
    console.log('OK: autorização do chat próprio, encaminhamento MQTT e envio de alerta com WhatsApp simulado.');
  });
});
