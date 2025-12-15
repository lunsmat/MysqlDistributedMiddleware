using MysqlDistributedMiddleware.Network;
using MysqlDistributedMiddleware.Persistence;
using MysqlDistributedMiddleware.Models;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware.Core
{
    public class Node
    {
        public Config Config { get; }
        public int Id => Config.LocalNode.Id;
        public NodeInfo[] OthersNodes => Config.OtherNodes;
        public int CoordinatorId { get; private set; } = 0;

        private readonly SocketServer Server;
        public MySqlExecutor LocalExecutor { get; }
        private readonly Coordinator Coordinator;
        private readonly LeaderElection Election;
        private readonly int HeartbeatInterval;
        private readonly int HeartbeatTimeout;

        private Dictionary<int, DateTime> LastHeartbeats = new Dictionary<int, DateTime>();

        private readonly List<bool> Votes = [];

        public Node(Config config)
        {
            Config = config;
            Server = new SocketServer(Config.LocalNode.Ip, Config.LocalNode.Port, this);
            LocalExecutor = new MySqlExecutor(Config.LocalNode.MySqlConnectionString);
            Coordinator = new Coordinator(this);
            Election = new LeaderElection(this);
            HeartbeatInterval = Config.HeartbeatIntervalMs;
            HeartbeatTimeout = Config.HeartbeatTimeoutMs;
        }

        public Coordinator GetCoordinator()
        {
            return Coordinator;
        }

        public LeaderElection GetElection()
        {
            return Election;
        }

        public async Task StartAsync()
        {
            Server.Start();
            StartHeartbeatLoop();
            StartHeartbeatMonitor();

            await Task.Delay(1000);
            if (CoordinatorId == 0) await Election.StartElectionAsync();
        }

        public void SetCoordinator(int id)
        {
            CoordinatorId = id;
            Console.WriteLine($"[INFO] Coordenador definido como {id}");
        }

        public async Task BroadcastAsync(Message message)
        {
            foreach (var node in OthersNodes)
            {
                if (!IsNodeActive(node.Id)) continue;
                var nodeMessage = new Message()
                {
                    Type = message.Type,
                    FromId = message.FromId,
                    ToId = message.ToId,
                    Payload = message.Payload,
                    Checksum = message.Checksum
                };

                await SocketClient.SendAsync(node.Ip, node.Port, nodeMessage);
            }
        }

        public void StartHeartbeatLoop()
        {
            Task.Run(async () =>
            {
                while (true)
                {
                    var heartbeat = new Message() { Type = MessageType.Heartbeat, FromId = Id, ToId = 0, Payload = "alive" };
                    heartbeat.Checksum = Checksum.Compute(heartbeat.Payload);
                    await BroadcastAsync(heartbeat);
                    await Task.Delay(HeartbeatInterval);
                }
            });
        }

        public bool IsNodeActive(int nodeId)
        {
            var node = Array.Find(OthersNodes, node => node.Id == nodeId);
            if (node == null) return false;

            if (!LastHeartbeats.TryGetValue(nodeId, out DateTime value)) return false;

            var diff = DateTime.UtcNow - value;

            if (diff.TotalMilliseconds > HeartbeatTimeout) return false;

            return true;
        }

        private void StartHeartbeatMonitor()
        {
            Task.Run(async () =>
            {
                while (true)
                {
                    foreach (var node in OthersNodes)
                    {
                        if (!LastHeartbeats.ContainsKey(node.Id))
                            LastHeartbeats[node.Id] = DateTime.UtcNow;

                        var diff = DateTime.UtcNow - LastHeartbeats[node.Id];

                        if (diff.TotalMilliseconds > HeartbeatTimeout)
                        {
                            // Console.WriteLine($"[FAIL] Nó {node.Id} falhou (timeout).");

                            if (CoordinatorId == node.Id)
                            {
                                Console.WriteLine("[FAIL] Coordenador caiu! Iniciando eleição...");
                                CoordinatorId = 0;
                                await Election.StartElectionAsync();
                            }
                        }
                    }

                    await Task.Delay(1000);
                }
            });
        }

        public async Task HandleIncomingMessageAsync(Message message)
        {
            switch (message.Type)
            {
                case MessageType.Heartbeat:
                    // Console.WriteLine($"[HB] de {message.FromId}");
                    LastHeartbeats[message.FromId] = DateTime.UtcNow;
                    break;
                case MessageType.LeaderElection:
                    if (this.Id > message.FromId)
                    {
                        var ok = new Message() { Type = MessageType.Vote, FromId = this.Id, ToId = message.FromId, Payload = "OK" };
                        ok.Checksum = Checksum.Compute(ok.Payload);

                        var target = Array.Find(OthersNodes, node => node.Id == message.FromId);
                        if (target != null) await SocketClient.SendAsync(target.Ip, target.Port, ok);
                        await Election.StartElectionAsync();
                    }
                    break;
                case MessageType.LeaderAnnouncement:
                    var leader = int.Parse(message.Payload);
                    SetCoordinator(leader);
                    break;
                case MessageType.Prepare:
                    Console.WriteLine($"[Prepare] de {message.FromId}: {message.Payload}");
                    var vote = true;
                    var voteMessage = new Message() { Type = MessageType.Vote, FromId = this.Id, ToId = message.FromId, Payload = vote ? "YES" : "NO" };
                    voteMessage.Checksum = Checksum.Compute(voteMessage.Payload);

                    var sender = Array.Find(OthersNodes, node => node.Id == message.FromId);
                    if (sender != null) await SocketClient.SendAsync(sender.Ip, sender.Port, voteMessage);
                    break;
                case MessageType.Vote:
                    Console.WriteLine($"[Vote] de {message.FromId}: {message.Payload}");
                    lock (Votes) { Votes.Add(message.Payload == "YES" || message.Payload == "OK"); }
                    break;
                case MessageType.Commit:
                    Console.WriteLine($"[Commit] aplicando: {message.Payload}");
                    await LocalExecutor.ExecuteAsync(message.Payload);
                    break;
                case MessageType.Abort:
                    Console.WriteLine("[Abort] received");
                    break;
                case MessageType.QueryRequest:
                    var sql = message.Payload;
                    if (IsReadQuery(sql))
                    {
                        var result = await LocalExecutor.ExecuteAsync(sql);
                        var response = new Message() { Type = MessageType.QueryResponse, FromId = this.Id, ToId = message.FromId, Payload = result.result };
                        response.Checksum = Checksum.Compute(response.Payload);

                        var origin = Array.Find(OthersNodes, node => node.Id == message.FromId);
                        if (origin != null) await SocketClient.SendAsync(origin.Ip, origin.Port, response);
                        Console.WriteLine(result.result);
                    }
                    else
                    {
                        if (this.CoordinatorId == this.Id)
                        {
                            var ok = await Coordinator.HandleWriteAsync(sql);
                            Console.WriteLine($"Resultado do Coordenador: {ok}");
                        }
                        else
                        {
                            var coordinator = FindNodeById(this.CoordinatorId);
                            if (coordinator != null)
                            {
                                var forwardMessage = new Message()
                                {
                                    Type = MessageType.QueryRequest,
                                    FromId = message.FromId,
                                    ToId = coordinator.Id,
                                    Payload = sql
                                };
                                forwardMessage.Checksum = Checksum.Compute(forwardMessage.Payload);
                                await SocketClient.SendAsync(coordinator.Ip, coordinator.Port, forwardMessage);
                            }
                            else
                            {
                                Console.WriteLine("Sem coordenador disponível");
                                await Election.StartElectionAsync();
                            }
                        }
                    }
                    break;
                case MessageType.QueryResponse:
                    Console.WriteLine($"[QueryResponse] de {message.FromId}: {message.Payload}");
                    break;
                default:
                    Console.WriteLine("[WARN] tipo de mensagem desconhecida");
                    break;
            }

            Console.WriteLine();
            Console.Write("> ");
        }

        public NodeInfo? FindNodeById(int id)
        {
            if (this.Id == id) return new NodeInfo(this.Id, Config.LocalNode.Ip, Config.LocalNode.Port);
            foreach (var node in OthersNodes) if (node.Id == id) return node;
            return null;
        }

        public async Task<System.Collections.Generic.List<bool>> CollectVotesAsync(int timeoutMs)
        {
            Votes.Clear();
            await Task.Delay(timeoutMs);
            lock (Votes) { return [.. Votes]; }
        }

        private static bool IsReadQuery(string sql){
            return sql.TrimStart().StartsWith("SELECT", StringComparison.OrdinalIgnoreCase);
        }
    }
}
