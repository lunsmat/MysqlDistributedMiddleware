using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using MysqlDistributedMiddleware.Models;

namespace MysqlDistributedMiddleware.Network
{
    public class SocketClient
    {
        public static async Task SendAsync(string ip, int port, Message message)
        {
            using var client = new TcpClient();
            try
            {
                await client.ConnectAsync(ip, port);
                using var stream = client.GetStream();
                using var streamWriter = new StreamWriter(stream, Encoding.UTF8) { AutoFlush = true };

                var json = JsonSerializer.Serialize(message);
                await streamWriter.WriteAsync(json);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERRO] Erro no SendAsync: {ex.Message}");
            }
        }
    }
}
