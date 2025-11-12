import asyncio

clients = set()

async def handle_client(reader, writer):
    try:

        writer.write("Введите ваше имя: ".encode())
        await writer.drain()
        username = (await reader.readuntil(b'\n')).decode().strip()


        message = f"{username} присоединился к чату!"
        await broadcast(message.encode())

        clients.add(writer)

        while True:
            data = await reader.readuntil(b'\n')
            message = f"{username}: {data.decode().strip()}"
            await broadcast(message.encode())

    except asyncio.IncompleteReadError:
        print(f"{username} отключился.")
    except Exception as e:
        print(f"Ошибка: {e}")
    finally:
        clients.remove(writer)
        await broadcast(f"{username} покинул чат.".encode())

async def broadcast(message):
    for client in clients:
        try:
            client.write(message + b'\n')
            await client.drain()
        except Exception as e:
            print(f"Ошибка при отправке сообщения клиенту: {e}")

async def start_server():
    server = await asyncio.start_server(handle_client, '127.0.0.1', 8888)
    addr = server.sockets[0].getsockname()
    print(f'Сервер запущен на {addr}')

    async with server:
        await server.serve_forever()

async def read_messages(reader):
    while True:
        try:
            message = await reader.readuntil(b'\n')
            print(message.decode().strip())
        except asyncio.IncompleteReadError:
            print("Соединение с сервером потеряно.")
            break
        except Exception as e:
            print(f"Ошибка при получении сообщения: {e}")
            break

async def send_messages(writer):
    while True:
        try:
            message = input()
            writer.write((message + '\n').encode())
            await writer.drain()
        except Exception as e:
            print(f"Ошибка при отправке сообщения: {e}")
            break

async def start_client():
    try:
        reader, writer = await asyncio.open_connection('127.0.0.1', 8888)
    except Exception as e:
        print(f"Не удалось подключиться к серверу: {e}")
        return

    username = input("Введите ваше имя: ")
    writer.write((username + '\n').encode())
    await writer.drain()


    await asyncio.gather(read_messages(reader), send_messages(writer))

if __name__ == "__main__":
    choice = input("Запустить сервер (s) или клиент (c)? ")

    if choice.lower() == 's':
        asyncio.run(start_server())
    elif choice.lower() == 'c':
        asyncio.run(start_client())
    else:
        print("Неверный выбор. Пожалуйста, выберите 's' для сервера или 'c' для клиента.")


