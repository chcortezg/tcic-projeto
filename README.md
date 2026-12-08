# Guardião do Quarto Gamer

Projeto da Unidade III de Tecnologias de Comunicação para Internet das Coisas (IMD0907/UFRN).

O Guardião simula a temperatura e a umidade de um quarto gamer. O Home Assistant mostra as leituras, o histórico e os controles do ar-condicionado virtual. Pelo WhatsApp, é possível consultar os dados e solicitar mudanças. Nenhum aparelho físico é controlado.

O simulador publica as leituras no Mosquitto a cada quatro segundos. Quando a temperatura chega a 30 °C, o Home Assistant publica um alerta MQTT e o bot o encaminha ao WhatsApp, sem consultar a IA. No modo ausente, o ar virtual liga automaticamente conforme os limites de temperatura e umidade e desliga quando o ambiente volta à faixa configurada.

## Instalação

Com Docker e Docker Compose instalados, execute na raiz do repositório:

```bash
docker compose up -d --build
docker compose --profile ia up -d ollama
docker compose exec ollama ollama pull qwen3:4b
```

Abra [http://localhost:8123](http://localhost:8123) e conclua a configuração inicial. Em **Configurações → Dispositivos e serviços**, adicione a integração **MQTT** com broker `mosquitto`, porta `1883` e usuário e senha em branco. Abra **Quarto Gamer** na barra lateral. O painel fica acessível localmente e a porta do broker não é publicada no host.

```bash
docker compose exec app python console.py /status
docker compose exec app python console.py "Qual é a temperatura atual do quarto?"
```

Para testar o alerta MQTT sem WhatsApp, deixe `docker compose exec app python -u console.py` aberto. No painel, com o ar e o modo ausente desligados, clique em **Normalizar** e depois em **Onda de calor**.

### WhatsApp

```bash
docker compose --profile whatsapp up -d --build whatsapp
docker compose --profile whatsapp logs -f --tail 80 whatsapp
```

Se aparecer um QR, escaneie em **WhatsApp → Aparelhos conectados → Conectar aparelho**. Quando o bot estiver pronto, envie `!quarto /status` na conversa consigo mesmo. A biblioteca `whatsapp-web.js` não é oficial. Para usar duas contas, copie `.env.example` para `.env`, defina `WA_SELF=0` e preencha `OPERATOR` com o número autorizado (DDI, DDD e número, só dígitos). Nesse modo, envie o comando à conta do bot sem o prefixo. Não publique o QR, o `.env` ou a pasta da sessão.

### Leitura pela API do Home Assistant (opcional)

Por padrão, o agente lê a mesma telemetria MQTT que alimenta o painel. Para consultar diretamente a API do Home Assistant, crie um token de acesso de longa duração no perfil de uma conta local, preferencialmente sem privilégios de administrador. Salve o token em `.secrets/ha_token`, com permissão de leitura restrita ao usuário local, e recrie o serviço:

```bash
docker compose -f compose.yaml -f compose.ha-api.yaml up -d --no-deps app
docker compose exec app python console.py /status
```

A resposta identifica a fonte. Se a API estiver indisponível, o agente usa as leituras do simulador. Ao executar outro `up` que inclua o app, passe os dois arquivos Compose para manter essa configuração.

## Agente e segurança

| Ferramenta | Função |
|---|---|
| `ler_sensor` | Consulta temperatura, umidade e estado do quarto. |
| `consultar_historico` | Calcula média, mínima, máxima e tendência das amostras registradas. |
| `controlar_ar` | Solicita ligar, desligar ou ajustar o ar virtual. |
| `modo_ausente` | Solicita ativar ou desativar o controle automático. |

O Qwen roda localmente pelo Ollama e seleciona as ferramentas. O código limita o acesso ao operador autorizado, valida as chamadas e usa tópicos MQTT fixos. Mudanças pelo chat exigem `SIM` em até 90 segundos. O alvo permitido é de 20 a 28 °C, o ar fica ligado por até 20 minutos por acionamento e o agente aceita até oito pedidos por minuto. A auditoria registra ator, pedido, interpretação e resultado; consulte com `docker compose exec app python console.py /auditoria`.

Se o modelo estiver indisponível, os comandos diretos, como `/status`, `/historico` e `/ligar 24`, e a automação de alerta continuam funcionando.

## Código e validação

- `app.py`: simulador, regras do quarto e agente.
- `bot/`: ponte entre WhatsApp e MQTT.
- `ha/`: configuração, painel e automação do Home Assistant.
- `tests/`: testes de lógica, integração MQTT e encaminhamento do bot.
- [Relatório](docs/Relatorio.pdf): arquitetura, ferramentas e decisões de segurança.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt amqtt==0.11.3
python -m unittest discover -s tests -v
python tests/integration.py
node tests/bot.test.cjs
```

Os testes automatizados simulam o Ollama e o cliente WhatsApp. A leitura pela API, o botão de onda de calor e a publicação do alerta foram verificados com Home Assistant e Mosquitto reais.

**Uso de IA:** um assistente de código apoiou o planejamento, a implementação, os testes e a revisão da documentação.
