"""Teste de MQTT local; broker amqtt e servidor Ollama simulado, sem WhatsApp."""
import asyncio
from contextlib import suppress
import json
import os
import socket
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import paho.mqtt.client as mqtt
from amqtt.broker import Broker

class ModelStub(BaseHTTPRequestHandler):
    def do_GET(self):
        assert self.headers["Authorization"] == "Bearer token-de-teste"
        values = {
            "/api/states/sensor.quarto_temperatura": "27.5",
            "/api/states/sensor.quarto_umidade": "58",
        }
        self.respond({"state": values[self.path]})

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.path == "/api/chat" and len(payload["tools"]) == 4
        question = payload["messages"][-1]["content"]
        assert question.endswith("/no_think") and payload["options"]["num_predict"] == 768
        if "histórico" in question:
            name, args = "consultar_historico", {"sensor":"temperatura","horas":1}
        elif "23 graus" in question:
            name, args = "controlar_ar", {"acao":"ligar","alvo":23}
        else:
            name, args = "ler_sensor", {"nome":"ambos"}
        self.respond({"done_reason":"stop","message":{"role":"assistant",
                           "tool_calls":[{"function":{"name":name,"arguments":args}}]}})

    def respond(self, data):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]

async def run():
    port=free_port()
    broker=Broker({"listeners":{"default":{"type":"tcp","bind":f"127.0.0.1:{port}"}},"plugins":{"amqtt.plugins.authentication.AnonymousAuthPlugin":{"allow_anonymous":True}}})
    await broker.start()
    model=ThreadingHTTPServer(("127.0.0.1",0),ModelStub)
    threading.Thread(target=model.serve_forever,daemon=True).start()
    received=[]
    observer=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id="iot-integration-test")
    observer.on_message=lambda c,u,m: received.append((m.topic,m.payload.decode()))
    observer.on_connect=lambda c,*args:c.subscribe([("quarto/#",0),("bot/saida",0),("homeassistant/#",0)])
    observer.connect("127.0.0.1", port)
    observer.loop_start()
    async def until(topic,check,timeout=14):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            for i,(t,value) in enumerate(received):
                if t==topic and check(value):
                    return received.pop(i)[1]
            await asyncio.sleep(.1)
        raise AssertionError(f"Não recebi {topic}")
    def send(id,text):
        observer.publish("bot/entrada",json.dumps({"id":id,"sender":"demo","text":text}),qos=1)
    with tempfile.TemporaryDirectory() as tmp:
        token = Path(tmp) / "ha-token"
        token.write_text("token-de-teste")
        app=await asyncio.create_subprocess_exec(sys.executable,str(Path(__file__).resolve().parents[1]/"app.py"),
            env={**os.environ,"MQTT_HOST":"127.0.0.1","MQTT_PORT":str(port),"OLLAMA_URL":f"http://127.0.0.1:{model.server_port}","DB":tmp+"/room.db","OPERATOR":"demo","HA_URL":f"http://127.0.0.1:{model.server_port}","HA_TOKEN_FILE":str(token)})
        try:
            await until("homeassistant/climate/quarto_ar/config",lambda v:json.loads(v)["mode_state_topic"]=="quarto/ar/mode")
            await until("quarto/temperatura",lambda v:float(v)==27)
            send("1","Como está o quarto?")
            await until("bot/saida",lambda v:"27.5" in v and "Home Assistant" in v)
            await asyncio.sleep(4.5)
            send("h","Quero o histórico")
            await until("bot/saida",lambda v:"média" in v)
            send("2","Liga o ar a 23 graus")
            await until("bot/saida",lambda v:"Confirma" in v)
            send("3","SIM")
            await until("quarto/ar/mode",lambda v:v=="cool")
            await until("bot/saida",lambda v:"23" in v and "ligado" in v)
            send("4","/desligar")
            await until("bot/saida",lambda v:"Confirma" in v)
            send("5","SIM")
            await until("bot/saida",lambda v:"desligado" in v)
            observer.publish("quarto/simular/calor","PRESS",qos=1)
            await until("quarto/temperatura",lambda v:float(v)>=30)
            await until("quarto/cenario",lambda v:v=="Onda de calor")
            print("OK: discovery, telemetria, leitura por API HA simulada, três ferramentas, confirmação e cenário MQTT.")
        finally:
            await asyncio.sleep(.2)
            app.terminate()
            await app.wait()
            observer.disconnect()
            await asyncio.sleep(.2)
            observer.loop_stop()
            model.shutdown()
            model.server_close()
            shutdown = asyncio.create_task(broker.shutdown())
            # aMQTT 0.11.3 can cancel its broadcast task after peers leave.
            with suppress(asyncio.CancelledError):
                await shutdown

if __name__=="__main__":
    asyncio.run(run())
