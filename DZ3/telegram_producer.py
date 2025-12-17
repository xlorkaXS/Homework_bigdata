import json
import asyncio
from telethon import TelegramClient, events
from telethon.tl.functions.channels import JoinChannelRequest
from kafka import KafkaProducer

# --- КОНФИГУРАЦИЯ ---
API_ID = 123 # вставить настояший ID
API_HASH = "asd" # вставить настоящий HASH 
KAFKA_BOOTSTRAP_SERVERS = ['localhost:29092']
TOPIC_NAME = 'telegram_data'

# Список ID из задания
CHANNELS = [
    1050820672, 1149896996, 1101170442, 1036362176, 
    1310155678, 1001872252, 1054549314, 1073571855
]

# Инициализация Kafka
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Инициализация клиента Telegram
client = TelegramClient('session_new', API_ID, API_HASH)

async def setup_channels():
    print(">>> Синхронизация: Загрузка списка подписок...")
    
    await client.get_dialogs()
    
    print(">>> Проверка каналов из задания...")
    
    # Список, куда мы сложим готовые объекты каналов для прослушки
    active_channels = []

    for channel_id in CHANNELS:
        # Пробуем разные варианты ID (с -100 и без)
        variants = [int(f"-100{channel_id}"), channel_id]
        
        found = False
        for target_id in variants:
            try:
                entity = await client.get_entity(target_id)
                print(f"SUCCESS: Найден канал '{entity.title}' (ID: {channel_id})")
                active_channels.append(target_id)
                found = True
                break # Если нашли, переходим к следующему
            except ValueError:
                continue # Пробуем следующий вариант ID
            except Exception as e:
                print(f"DEBUG: Ошибка при поиске {target_id}: {e}")

        if not found:
            print(f"WARNING: Не удалось найти канал с ID {channel_id}. Убедитесь, что вы точно подписаны.")

    return active_channels

# Обработчик будет привязан динамически
@client.on(events.NewMessage())
async def handler(event):
    # Проверяем, пришло ли сообщение из нужного канала
    chat_id = event.chat_id
    # Превращаем -10012345 в 12345
    raw_id = int(str(chat_id).replace("-100", ""))
    
    if raw_id in CHANNELS:
        try:
            sender = await event.get_sender()
            username = "Unknown"
            
            # Пытаемся достать username или имя
            if sender:
                if hasattr(sender, 'username') and sender.username:
                    username = sender.username
                elif hasattr(sender, 'first_name') and sender.first_name:
                    username = sender.first_name
                elif hasattr(sender, 'title'): # Если пишет канал от своего имени
                    username = sender.title
            
            message_data = {
                'username': username,
                'channel_id': raw_id,
                'timestamp': event.date.timestamp()
            }
            
            producer.send(TOPIC_NAME, message_data)
            print(f"--> Отправлено в Kafka: {username} | Канал: {raw_id}")
            
        except Exception as e:
            print(f"Ошибка обработки сообщения: {e}")

async def main():
    await client.start()
    
    # 1. Находим каналы и прогреваем кэш
    active_ids = await setup_channels()
    
    print(f"\n>>> Прослушка {len(active_ids)} каналов...")
    print(">>> Оставьте это окно открытым и ждите новых сообщений в Telegram.")
    print(">>> (Spark в соседнем окне должен подхватить данные)")
    
    await client.run_until_disconnected()

if __name__ == '__main__':
    with client:
        client.loop.run_until_complete(main())