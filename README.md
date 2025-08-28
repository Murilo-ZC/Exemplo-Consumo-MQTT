# Exemplo-Consumo-MQTT

Repositório de exemplo para consumo de tópicos MQTT

## Preparação

- Clonar o repositório
- Iniciar um venv (Opcional, mas fortemente recomendado):

```sh
# MAC ou Linux
python3 -m venv venv 
# Windows
#python -m venv venv 
# Ativar o venv
# MAC ou Linux
source ./venv/bin/activate
# Windows
#.\venv\Scripts\activate
```

- Instalar as dependencias:

```sh
# Mac ou Linux
python3 - m pip install -r requirements.txt
# Windows
#python - m pip install -r requirements.txt
```

- Criar uma cópia do `.env.sample` como `.env` e preencher os valores das variáveis de ambiente.
- Rodar primeiro o código: `listando_topicos_disponiveis.py` para ter uma lista com todos os tópicos disponíveis
- Rodar o programa `main.py` e ser feliz com logs!!
