const mqtt = require('mqtt');
const qr = require('qrcode-terminal');
const {Client, LocalAuth} = require('whatsapp-web.js');

const self = process.env.WA_SELF !== '0';
const operator = process.env.OPERATOR || 'demo';
if (!self && !/^\d{8,15}$/.test(operator)) throw Error('No modo remoto, OPERATOR deve ser o número autorizado com DDI.');
const connection = mqtt.connect('mqtt://' + (process.env.MQTT_HOST || 'localhost') + ':' + (process.env.MQTT_PORT || 1883), {
  username: process.env.MQTT_USER, password: process.env.MQTT_PASSWORD, queueQoSZero: false
});
const client = new Client({authStrategy: new LocalAuth(), puppeteer: {
  executablePath: process.env.PUPPETEER_EXECUTABLE_PATH,
  args: ['--no-sandbox','--disable-dev-shm-usage'], headless: true
}});
let own, destination, ready = false;
let selfIds = new Set();
let sendChain = Promise.resolve();
client.on('qr', code => { console.log('Escaneie em Aparelhos conectados > Conectar aparelho.'); qr.generate(code,{small:true}); });
client.on('ready', async () => {
  try {
    own = client.info.wid._serialized;
    if (!/^\d+@(c\.us|lid)$/.test(own)) throw Error('Identificador da conta não reconhecido.');
    selfIds = new Set([own]);
    if (self) {
      try {
        const [ids] = await client.getContactLidAndPhone([own]);
        for (const id of [ids?.lid, ids?.pn]) if (id) selfIds.add(id);
      } catch {}
    }
    destination = self ? own : (await client.getNumberId(operator))?._serialized;
    if (!destination) throw Error('Número autorizado não encontrado.');
    ready = true;
    console.log(self ? 'WhatsApp pronto. Abra a conversa com você mesmo e envie: !quarto /status' : 'WhatsApp pronto para o número permitido.');
  } catch (e) { console.error(e.message); }
});
client.on('auth_failure', e=>console.error('Falha no login WhatsApp:',e));
client.on('disconnected', reason=>{
  ready=false;
  console.error('WhatsApp desconectado:',reason);
  if (reason !== 'LOGOUT') process.exit(1);
});
connection.on('connect',()=>connection.subscribe('bot/saida',{qos:1},err=>{
  if (err) console.error('Falha na assinatura MQTT:',err.message);
  else console.log('MQTT conectado: escutando bot/saida.');
}));
connection.on('error', e=>console.error('MQTT:',e.message));

client.on('message_create', async m => {
  if (!ready || !connection.connected || m.type !== 'chat' || m.hasMedia || typeof m.body !== 'string') return;
  if (m.timestamp && Date.now()/1000 - m.timestamp > 90) return;
  let content = m.body.trim();
  if (self) {
    if (!m.fromMe || !selfIds.has(m.to) || !/^!quarto\s+/i.test(content)) return;
    content = content.replace(/^!quarto\s+/i,'');
  } else {
    if (m.fromMe || !/^\d+@(c\.us|lid)$/.test(m.from)) return;
    try {
      if (m.from !== destination) {
        const contact = await m.getContact();
        const number = (await contact.getFormattedNumber()).replace(/\D/g,'');
        if (number !== operator) return;
      }
      destination = m.from;
    } catch { return; }
  }
  if (!content || content.length > 600) return;
  connection.publish('bot/entrada',JSON.stringify({id:m.id.id,sender:operator,text:content}),{qos:1,retain:false});
});
connection.on('message', (_topic,bytes,packet) => {
  if (!ready || packet.retain || bytes.length > 4096) return;
  try {
    const event = JSON.parse(bytes.toString());
    if (!['reply','alert'].includes(event.kind) || typeof event.text !== 'string' || event.text.length > 3500) return;
    const dest = destination, content = 'Guardião: ' + event.text;
    sendChain = sendChain.then(async () => {
      if (ready) {
        await client.sendMessage(dest,content);
        console.log(event.kind === 'alert' ? 'Alerta enviado ao WhatsApp.' : 'Resposta enviada ao WhatsApp.');
      }
    }).catch(e => console.error('Falha ao enviar resposta:',e.message));
  } catch (e) { console.error('Saída MQTT inválida:',e.message); }
});
client.initialize().catch(e=>{ console.error('Erro ao iniciar WhatsApp:',e.message); process.exit(1); });
