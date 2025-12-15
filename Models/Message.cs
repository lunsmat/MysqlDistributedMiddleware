namespace MysqlDistributedMiddleware.Models
{
    public enum MessageType {
        Heartbeat,
        QueryRequest,
        QueryResponse,
        Prepare,
        Vote,
        Commit,
        Abort,
        CoordinatorAnnouncement,
        LeaderElection,
        LeaderAnnouncement
    }

    public class Message
    {
        public MessageType Type { get; set; }
        public int FromId { get; set; }
        public int ToId { get; set; } // 0 para broadcast
        public required string Payload { get; set; }
        public uint Checksum { get; set; }
    }
}
