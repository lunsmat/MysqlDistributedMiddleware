using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using MysqlDistributedMiddleware.Core;
using MysqlDistributedMiddleware.Models;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware.Network
{
    public class SocketServer(string ip, int port, Node owner)
    {
        private readonly TcpListener Listener = new TcpListener(IPAddress.Parse(ip), port);
        private readonly Node Owner = owner;

        public void Start()
        {
            Listener.Start();
            Task.Run(async () =>
            {
                while (true)
                {
                    var client = await Listener.AcceptTcpClientAsync();
                    _ = HandleClient(client);
                }
            });
        }

        private async Task HandleClient(TcpClient client)
        {
            using var stream = client.GetStream();
            using var streamReader = new StreamReader(stream, Encoding.UTF8);
            using var streamWriter = new StreamWriter(stream, Encoding.UTF8) { AutoFlush = true };

            var json = await streamReader.ReadLineAsync();
            if (string.IsNullOrEmpty(json)) return;

            Message? message = null;
            try
            {
                message = JsonSerializer.Deserialize<Message>(json);
                if (message == null) return;
                var checksum = Checksum.Compute(message.Payload);
                if (checksum != message.Checksum)
                {
                    Console.WriteLine($"[WARN] Checksum incompatível do nó {message.FromId}");
                    return;
                }

                await Owner.HandleIncomingMessageAsync(message);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERRO] Erro no HandleClient: {ex.Message}");
            }
        }
    }
}
