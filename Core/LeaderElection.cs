using MysqlDistributedMiddleware.Models;
using MysqlDistributedMiddleware.Network;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware.Core
{
    public class LeaderElection(Node node)
    {
        private readonly Node Node = node;

        public async Task StartElectionAsync()
        {
            Console.WriteLine("[Election] Iniciando eleição...");

            foreach (var node in Node.OthersNodes)
            {
                if (!Node.IsNodeActive(node.Id)) continue;

                if (node.Id > Node.Id)
                {
                    var message = new Message() { Type = MessageType.LeaderElection, FromId = Node.Id, ToId = node.Id, Payload = "election" };
                    message.Checksum = Checksum.Compute(message.Payload);
                    await SocketClient.SendAsync(node.Ip, node.Port, message);
                }
            }

            await Task.Delay(2000);
            if (Node.CoordinatorId == 0)
            {
                Node.SetCoordinator(Node.Id);
                var message = new Message() { Type = MessageType.LeaderAnnouncement, FromId = Node.Id, ToId = 0, Payload = Node.Id.ToString() };
                message.Checksum = Checksum.Compute(message.Payload);
                await Node.BroadcastAsync(message);
            }
        }
    }
}
