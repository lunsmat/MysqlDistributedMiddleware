using MysqlDistributedMiddleware.Core;
using MysqlDistributedMiddleware.Models;
using MysqlDistributedMiddleware.Network;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware.UI
{
    public class SimpleConsoleUI(Node node)
    {
        private readonly Node Node = node;

        public async Task RunAsync(){
            Console.WriteLine("Console UI pronta. Digite SQL ou 'exit'");

            while (true)
            {
                Console.Write("> ");
                var line = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(line)) continue;

                if (line.Equals("exit", StringComparison.OrdinalIgnoreCase)) break;

                var message = new Message() { Type = MessageType.QueryRequest, FromId = Node.Id, ToId = 0, Payload = line };
                message.Checksum = Checksum.Compute(message.Payload);

                if (line.TrimStart().StartsWith("SELECT", StringComparison.OrdinalIgnoreCase))
                {
                    var result = await Node.LocalExecutor.ExecuteAsync(line);
                    Console.WriteLine("Resultado:\n" + result.result);
                    Console.WriteLine($"Executado no nó {Node.Id}");
                }
                else
                {
                    if (Node.CoordinatorId == Node.Id)
                    {
                        var ok = await Node.GetCoordinator().HandleWriteAsync(line);
                        Console.WriteLine("Write result: " + ok);
                    }
                    else
                    {
                        var coord = Node.FindNodeById(Node.CoordinatorId);
                        if (coord != null) await SocketClient.SendAsync(coord.Ip, coord.Port, message);
                        else { Console.WriteLine("Sem coordenador, iniciando eleição..."); await Node.GetElection().StartElectionAsync(); }
                    }
                }
            }
        }
    }
}
