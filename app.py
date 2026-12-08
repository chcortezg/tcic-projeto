import json
import math
import os
import queue
import re
import sqlite3
import time
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout

import paho.mqtt.client as mqtt

ROOT = "quarto"
AV = ROOT + "/online"
OP = os.getenv("OPERATOR", "demo")
MUTATIONS = {"controlar_ar", "modo_ausente"}
HELP = "/status, /historico, /ligar 24, /desligar, /ausente on ou /ausente off"
PROMPT = (
    "Você interpreta pedidos para um quarto gamer simulado. Use as ferramentas. "
    "Consulta geral: ler_sensor com nome ambos. Temperatura ou umidade atual: ler_sensor. "
    "Histórico, média, mínimo, máximo ou tendência: consultar_historico; use horas=1 se omitido. "
    "Pedidos explícitos de ligar, desligar ou ajustar o ar: controlar_ar. "
    "Para ativar ou desativar explicitamente o modo ausente: modo_ausente. "
    "Não invente leituras, tópicos ou comandos. Pedidos condicionais ou alertas personalizados "
    "não são suportados: não chame ferramentas de alteração nesses casos. "
    "Faça as chamadas necessárias em uma resposta, com no máximo uma ação de alteração."
)
TOOLS = [
    ("ler_sensor", "Leia o ambiente atual. Use ambos para status geral.", {"nome": {"enum": ["temperatura", "umidade", "ambos"], "type": "string"}}),
    ("consultar_historico", "Calcule média, mínima, máxima e tendência.", {"sensor": {"enum": ["temperatura", "umidade"], "type": "string"}, "horas": {"type": "number", "minimum": 0.01, "maximum": 24}}),
    ("controlar_ar", "Solicite mudança no ar virtual. Alvo em Celsius; ligue/ajuste somente quando pedido.", {"acao": {"enum": ["ligar", "desligar", "ajustar"], "type": "string"}, "alvo": {"type": "integer", "minimum": 20, "maximum": 28}}),
    ("modo_ausente", "Ative ou desative explicitamente o modo ausente.", {"ativo": {"type": "boolean"}}),
]
SCHEMAS = [{"type": "function", "function": {"name": n, "description": d, "parameters": {"type": "object", "properties": p, "required": [next(iter(p))] + (["horas"] if n == "consultar_historico" else []), "additionalProperties": False}}} for n, d, p in TOOLS]


def chat(messages):
    model = os.getenv("OLLAMA_MODEL", "qwen3:4b")
    if model.startswith("qwen3:"):
        messages = [
            {**m, "content": m["content"] + "\n/no_think"} if m["role"] == "user" else m
            for m in messages
        ]
    data = {"model": model, "messages": messages, "stream": False, "think": False,
            "tools": SCHEMAS, "options": {"temperature": 0, "num_ctx": 4096, "num_predict": 768}}
    url = os.getenv("OLLAMA_URL", "http://localhost:11434").rstrip("/") + "/api/chat"
    request = urllib.request.Request(url, json.dumps(data).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=35) as response:
        result = json.load(response)
    message = result["message"]
    if result.get("done_reason") == "length" and not message.get("tool_calls"):
        raise RuntimeError("Modelo atingiu o limite antes de chamar uma ferramenta")
    return message


def ha_readings():
    url = os.getenv("HA_URL", "http://homeassistant:8123").rstrip("/")
    token_path = os.getenv("HA_TOKEN_FILE")
    if not token_path:
        return None
    with open(token_path, encoding="utf-8") as f:
        token = f.read().strip()
    readings = {}
    for sensor in ("temperatura", "umidade"):
        req = urllib.request.Request(f"{url}/api/states/sensor.quarto_{sensor}",
                                     headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=2) as res:
            value = float(json.load(res)["state"])
        if not math.isfinite(value):
            raise ValueError("Leitura inválida do Home Assistant")
        readings[sensor] = value
    return readings


class Room:
    def __init__(self, db, publish, model=chat, clock=time.time, read_ha=ha_readings):
        self.db = sqlite3.connect(db)
        self.db.execute("create table if not exists samples(ts real, temperatura real, umidade real)")
        self.db.execute("create index if not exists samples_ts on samples(ts)")
        self.db.execute("create table if not exists audit(ts real, actor text, request text, interpretation text, result text)")
        self.db.commit()
        self.pub, self.model, self.clock = publish, model, clock
        self.temp, self.rh, self.target = 27., 58., 24
        self.on, self.away, self.hot = False, False, False
        self.read_ha = read_ha
        self.started, self.cooldown, self.pending = 0, 0, None
        self.requests = deque()
        self.seen = {}
        self.last_publish = 0

    def discovery(self):
        common = {"availability_topic": AV, "device": {"identifiers": ["guardiao_quarto"], "name": "Guardião do Quarto Gamer", "model": "Simulador MQTT"}}
        items = [
            ("sensor", "quarto_temperatura", {"state_topic": "quarto/temperatura", "device_class": "temperature", "unit_of_measurement": "°C", "state_class": "measurement"}),
            ("sensor", "quarto_umidade", {"state_topic": "quarto/umidade", "device_class": "humidity", "unit_of_measurement": "%", "state_class": "measurement"}),
            ("climate", "quarto_ar", {"modes": ["off", "cool"], "min_temp": 20, "max_temp": 28, "temp_step": 1, "temperature_unit": "C",
             "current_temperature_topic": "quarto/temperatura", "mode_command_topic": "quarto/ar/mode/set", "mode_state_topic": "quarto/ar/mode",
             "temperature_command_topic": "quarto/ar/target/set", "temperature_state_topic": "quarto/ar/target", "action_topic": "quarto/ar/action"}),
            ("switch", "quarto_ausente", {"command_topic": "quarto/ausente/set", "state_topic": "quarto/ausente", "retain": False}),
            ("button", "quarto_onda_calor", {"command_topic": "quarto/simular/calor", "payload_press": "PRESS", "qos": 1}),
            ("button", "quarto_normalizar", {"command_topic": "quarto/simular/normal", "payload_press": "PRESS", "qos": 1}),
            ("sensor", "quarto_cenario", {"state_topic": "quarto/cenario", "icon": "mdi:weather-sunny"}),
        ]
        for component, key, extra in items:
            self.pub(f"homeassistant/{component}/{key}/config",
                     {**common, **extra, "name": key.replace("_", " ").title(), "unique_id": key, "default_entity_id": f"{component}.{key}"}, True)
        self.pub(AV, "online", True)

    def output(self, capture=True):
        self.pub("quarto/temperatura", round(self.temp, 1), True)
        self.pub("quarto/umidade", round(self.rh, 1), True)
        self.state()
        self.pub("quarto/cenario", "Onda de calor" if self.hot else "Normal", True)
        if capture:
            self.db.execute("insert into samples values (?,?,?)", (self.clock(), round(self.temp,1), round(self.rh,1)))
            self.db.execute("delete from samples where ts < ?", (self.clock()-7*86400,))
            self.db.commit()
        self.last_publish = self.clock()

    def state(self):
        cooling = self.on and self.temp > self.target + .1
        self.pub("quarto/ar/mode", "cool" if self.on else "off", True)
        self.pub("quarto/ar/target", self.target, True)
        self.pub("quarto/ar/action", "cooling" if cooling else "idle" if self.on else "off", True)
        self.pub("quarto/ausente", "ON" if self.away else "OFF", True)

    def tick(self):
        now = self.clock()
        if self.on and now - self.started >= 1200:
            self.on, self.cooldown = False, now + 300
            self.log("sistema", "limite", "tempo máximo de 20 min", "Ar desligado; pausa de 5 min")
        if self.away and now >= self.cooldown:
            if not self.on and (self.temp >= 30.5 or (self.rh >= 72 and self.temp >= 26)):
                self.on, self.started, self.target = True, now, 24
                self.log("sistema", "modo ausente", "limiar de calor ou umidade", "Ar ligado a 24 °C")
            elif self.on and self.temp <= 26 and self.rh <= 65:
                self.on, self.cooldown = False, now + 60
                self.log("sistema", "modo ausente", "faixa de retorno", "Ar desligado")
        if self.on:
            self.temp = max(self.target, self.temp - .3) if self.temp >= self.target else min(self.target, self.temp + .1)
            self.rh = max(50., self.rh - .5)
        elif self.hot:
            self.temp, self.rh = min(34., self.temp + .45), min(80., self.rh + .6)
        else:
            self.temp += (27. - self.temp)*.12
            self.rh += (58. - self.rh)*.12
        self.output()

    def log(self, actor, request, interpretation, result):
        self.db.execute("insert into audit values (?,?,?,?,?)", (self.clock(), actor, request[:600], interpretation[:1000], result[:1000]))
        self.db.commit()
        print(json.dumps({"actor": actor, "intent": interpretation, "result": result}, ensure_ascii=False), flush=True)

    def validate(self, name, args):
        if not isinstance(args, dict):
            raise ValueError("Argumentos inválidos")
        allowed = next((set(p) for n, d, p in TOOLS if n == name), set())
        if not allowed or args.keys() - allowed:
            raise ValueError("Ferramenta ou argumento não autorizado")
        if name == "ler_sensor" and args.get("nome") not in ("temperatura", "umidade", "ambos"):
            raise ValueError("Sensor não autorizado")
        if name == "consultar_historico":
            sensor, hours = args.get("sensor"), args.get("horas")
            if sensor not in ("temperatura", "umidade") or type(hours) not in (int, float) or not .01 <= hours <= 24:
                raise ValueError("Período ou sensor inválido")
        if name == "modo_ausente" and type(args.get("ativo")) is not bool:
            raise ValueError("Modo ausente inválido")
        if name == "controlar_ar":
            action, target = args.get("acao"), args.get("alvo", self.target)
            if action not in ("ligar", "desligar", "ajustar") or type(target) is not int or not 20 <= target <= 28:
                raise ValueError("Ações permitidas: ligar, desligar ou ajustar entre 20 e 28 °C")

    def execute(self, name, args):
        self.validate(name, args)
        if name == "ler_sensor":
            which = args["nome"]
            source = "simulador MQTT"
            values = {"temperatura": self.temp, "umidade": self.rh}
            try:
                readings = self.read_ha()
                if readings is not None:
                    values, source = readings, "Home Assistant"
            except (OSError, ValueError, KeyError):
                source = "simulador MQTT; HA indisponível"
            temp = f"{values['temperatura']:.1f} °C"
            humidity = f"{values['umidade']:.1f}%"
            source = f" Fonte: {source}."
            if which == "ambos":
                mode = "ligado" if self.on else "desligado"
                away = "ativo" if self.away else "inativo"
                return f"Quarto: {temp}, umidade {humidity}. Ar {mode}, alvo {self.target} °C. Modo ausente {away}." + source
            return f"{which.capitalize()}: {temp if which == 'temperatura' else humidity}." + source
        if name == "consultar_historico":
            sensor, hours = args["sensor"], args["horas"]
            col = 0 if sensor == "temperatura" else 1
            rows = self.db.execute("select temperatura, umidade from samples where ts >= ? order by ts", (self.clock()-hours*3600,)).fetchall()
            if len(rows) < 2:
                return "Ainda não há histórico suficiente. Aguarde pelo menos duas leituras."
            vals = [r[col] for r in rows]
            delta = vals[-1]-vals[0]
            trend = "subida" if delta >= .2 else "queda" if delta <= -.2 else "estável"
            unit = "°C" if col == 0 else "%"
            return f"{sensor.capitalize()} • últimas {hours:g} h ({len(vals)} leituras): média {sum(vals)/len(vals):.1f}, mínima {min(vals):.1f}, máxima {max(vals):.1f} {unit}. Tendência (primeira à última): {trend} ({delta:+.1f} {unit})."
        if name == "modo_ausente":
            self.away = args["ativo"]
            self.state()
            return "Modo ausente ativado." if self.away else "Modo ausente desativado."
        action, target = args.get("acao"), args.get("alvo", self.target)
        if action == "desligar":
            if self.on:
                self.on = False
                self.cooldown = max(self.cooldown, self.clock() + 60)
            self.state()
            return "Ar virtual desligado."
        if action == "ligar" and not self.on and self.clock() < self.cooldown:
            return "Ar em pausa de proteção. Tente novamente após o intervalo."
        self.target = target
        if action == "ligar" and not self.on:
            self.on, self.started = True, self.clock()
        self.state()
        return f"Ar virtual {'ligado' if self.on else 'desligado'}; alvo {self.target} °C."

    def request_action(self, name, args):
        self.validate(name, args)
        args = dict(args)
        if name == "modo_ausente":
            detail = ("ativar" if args["ativo"] else "desativar") + " o modo ausente"
        else:
            action = args["acao"]
            detail = action + " o ar virtual"
            if action != "desligar":
                args.setdefault("alvo", self.target)
                detail += f" a {args['alvo']} °C"
        self.pending = (self.clock() + 90, name, args)
        return f"Confirma {detail}? Responda SIM em até 90 s ou NÃO para cancelar."

    def message(self, data):
        if not isinstance(data, dict) or data.get("sender") != OP:
            return
        body, ident = data.get("text"), data.get("id")
        if not isinstance(body,str) or not 0 < len(body) <= 600 or not isinstance(ident,str) or not 0 < len(ident) <= 150:
            return
        now = self.clock()
        self.seen = {k:t for k,t in self.seen.items() if now-t < 300}
        if ident in self.seen:
            return
        self.seen[ident] = now
        while self.requests and now - self.requests[0] >= 60:
            self.requests.popleft()
        if len(self.requests) >= 8:
            self.log(OP, body, "limite de mensagens", "ignorado")
            return
        self.requests.append(now)
        intent = []
        try:
            result = self.answer(body.strip(), intent)
        except ValueError as e:
            result = "Pedido recusado: " + str(e)
            intent.append("validação")
        except Exception as e:
            print(f"Falha de ferramenta/modelo: {type(e).__name__}", flush=True)
            result = f"Não consegui usar o modelo neste momento. Use: {HELP}."
            intent.append("fallback")
        self.log(OP, body, "; ".join(intent), result)
        self.pub("bot/saida", {"kind":"reply", "text":result}, False)

    def answer(self, body, intent):
        cmd = body.casefold()
        if cmd in ("sim", "não", "nao"):
            entry, self.pending = self.pending, None
            intent.append("confirmação")
            if not entry or entry[0] <= self.clock():
                return "Não há ação pendente válida."
            if cmd != "sim":
                return "Ação cancelada."
            _, name, args = entry
            intent.append(f"{name} {args}")
            return self.execute(name, args)
        self.pending = None
        direct = {"/status": ("ler_sensor", {"nome":"ambos"}), "/historico": ("consultar_historico", {"sensor":"temperatura","horas":1}),
                  "/ausente on": ("modo_ausente", {"ativo":True}), "/ausente off": ("modo_ausente", {"ativo":False}),
                  "/desligar": ("controlar_ar", {"acao":"desligar"}), "/ligar": ("controlar_ar", {"acao":"ligar"})}
        if re.fullmatch(r"/ligar [0-9]{1,2}",cmd):
            direct[cmd] = ("controlar_ar", {"acao":"ligar","alvo":int(cmd.split()[1])})
        if cmd in direct:
            name,args = direct[cmd]
            intent.append(f"{name} {args}")
            return self.request_action(name,args) if name in MUTATIONS else self.execute(name,args)
        if cmd.startswith("/"):
            raise ValueError(f"Comando desconhecido. Use: {HELP}.")
        return self.answer_model(body, intent)

    def answer_model(self, body, intent):
        messages = [{"role":"system","content":PROMPT}, {"role":"user","content":body}]
        calls = self.model(messages).get("tool_calls") or []
        if not calls:
            return f"Não identifiquei uma ação disponível. Você também pode usar: {HELP}."
        if not isinstance(calls, list) or len(calls) > 4:
            raise ValueError("Lista de ferramentas inválida")
        actions = []
        for call in calls:
            try:
                function = call["function"]
                name, args = function["name"], function.get("arguments", {})
                if isinstance(args, str):
                    args = json.loads(args)
                if not isinstance(name, str):
                    raise ValueError
            except (TypeError, KeyError, ValueError, AttributeError) as e:
                raise ValueError("Chamada de ferramenta inválida") from e
            self.validate(name, args)
            actions.append((name, args))
        if sum(name in MUTATIONS for name, _ in actions) > 1:
            raise ValueError("Uma alteração por pedido")
        if any(name in MUTATIONS for name, _ in actions) and re.search(
            r"\b(?:se|quando|caso|sempre que)\b", body.casefold()
        ):
            raise ValueError("Pedidos condicionais de controle não são aceitos. Consulte o sensor ou use o modo ausente.")
        replies = []
        for name, args in actions:
            intent.append(f"{name} {args}")
            if name not in MUTATIONS:
                replies.append(self.execute(name, args))
        for name, args in actions:
            if name in MUTATIONS:
                replies.append(self.request_action(name, args))
        return " ".join(replies)

    def dashboard(self, topic, value):
        if topic == "quarto/simular/calor" and value == "PRESS":
            self.hot, self.temp, self.rh = True, 29.2, 68.
            self.log("cenário", topic, "simular calor", "Onda de calor iniciada")
        elif topic == "quarto/simular/normal" and value == "PRESS":
            self.hot, self.temp, self.rh = False, 27., 58.
            self.log("cenário", topic, "normalizar", "Condições iniciais restauradas")
        elif topic == "quarto/ausente/set" and value in ("ON","OFF"):
            self.log("painel", value, "modo_ausente", self.execute("modo_ausente", {"ativo":value=="ON"}))
        elif topic == "quarto/ar/mode/set" and value in ("cool","off"):
            self.log("painel", value, "controlar_ar", self.execute("controlar_ar", {"acao":"ligar" if value=="cool" else "desligar"}))
        elif topic == "quarto/ar/target/set":
            target = float(value)
            if not target.is_integer():
                raise ValueError("Alvo deve ser inteiro")
            self.log("painel", value, "ajustar", self.execute("controlar_ar", {"acao":"ajustar","alvo":int(target)}))
        else:
            return
        self.output()


def main():
    events = queue.Queue(maxsize=64)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="guardiao-quarto")
    if os.getenv("MQTT_USER"):
        client.username_pw_set(os.environ["MQTT_USER"],os.getenv("MQTT_PASSWORD"))
    client.will_set(AV,"offline",1,True)
    def publish(t,v,retain=False):
        client.publish(t,v if isinstance(v,str) else json.dumps(v,ensure_ascii=False),qos=1,retain=retain)
    executor = ThreadPoolExecutor(max_workers=1)
    def chat_while_sampling(messages):
        future = executor.submit(chat, messages)
        while True:
            try:
                return future.result(timeout=.3)
            except FutureTimeout:
                if future.done():
                    return future.result()
                if time.time() - room.last_publish >= 4:
                    room.tick()
    room = Room(os.getenv("DB","quarto.sqlite"),publish,chat_while_sampling)
    def on_connect(c,u,flags,reason,properties):
        if reason.is_failure:
            print(reason,flush=True)
            return
        c.subscribe([("bot/entrada",1),("quarto/+/set",1),("quarto/ar/+/set",1),("quarto/simular/+",1),("homeassistant/status",1)])
        try:
            events.put_nowait(("startup",""))
        except queue.Full:
            pass
    def on_message(c,u,msg):
        if msg.retain or len(msg.payload)>4096:
            return
        try:
            events.put_nowait((msg.topic,msg.payload.decode()))
        except (queue.Full,UnicodeError):
            pass
    client.on_connect,client.on_message = on_connect,on_message
    client.connect_async(os.getenv("MQTT_HOST","localhost"),int(os.getenv("MQTT_PORT","1883")))
    client.loop_start()
    next_tick = time.monotonic()+4
    try:
        while True:
            if time.monotonic() >= next_tick:
                room.tick()
                next_tick = time.monotonic()+4
            try:
                t,v = events.get(timeout=.25)
                if t == "startup" or (t == "homeassistant/status" and v == "online"):
                    room.discovery()
                    room.output()
                elif t == "bot/entrada":
                    room.message(json.loads(v))
                elif t.startswith("quarto/"):
                    room.dashboard(t,v)
            except queue.Empty:
                pass
            except (ValueError,TypeError,KeyError) as e:
                print(f"Entrada ignorada: {type(e).__name__}",flush=True)
    finally:
        try:
            client.publish(AV,"offline",qos=1,retain=True).wait_for_publish(timeout=2)
        except RuntimeError:
            pass
        client.disconnect()
        client.loop_stop()

if __name__ == "__main__":
    main()
