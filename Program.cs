using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using MysqlDistributedMiddleware.Core;
using MysqlDistributedMiddleware.UI;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware
{
    public record NodeInfo(int Id, string Ip, int Port);

    public record LocalNode(int Id, string Ip, int Port, string MySqlConnectionString);

    public record Config(LocalNode LocalNode, NodeInfo[] OtherNodes, int HeartbeatIntervalMs, int HeartbeatTimeoutMs);

    public class Program
    {
        public static async Task Main(string[] args)
        {
            Console.WriteLine("Iniciando Middleware");
            var configText = File.ReadAllText("appsettings.json");
            var config = JsonSerializer.Deserialize<Config>(configText, new JsonSerializerOptions() { PropertyNameCaseInsensitive = true });
            if (config == null)
            {
                Console.WriteLine("Erro, config nula");
                return;
            }

            var node = new Node(config);
            await node.StartAsync();

            var ui = new SimpleConsoleUI(node);
            await ui.RunAsync();
        }
    }
}
