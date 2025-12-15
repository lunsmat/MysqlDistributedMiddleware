using MysqlDistributedMiddleware.Models;
using MysqlDistributedMiddleware.Utils;

namespace MysqlDistributedMiddleware.Core
{
    public class TwoPhaseCommit(Node node)
    {
        private readonly Node Node = node;

        public async Task<bool> CoordinateCommitAsync(string sql)
        {
            var prepare = new Message() { Type = MessageType.Prepare, FromId = Node.Id, ToId = 0, Payload = sql };
            prepare.Checksum = Checksum.Compute(prepare.Payload);

            await Node.BroadcastAsync(prepare);

            var votes = await Node.CollectVotesAsync(Node.Config.HeartbeatTimeoutMs);
            if (votes.TrueForAll(vote => vote))
            {
                var commit = new Message() { Type = MessageType.Commit, FromId = Node.Id, ToId = 0, Payload = sql };
                commit.Checksum = Checksum.Compute(commit.Payload);
                await Node.BroadcastAsync(commit);

                var (success, result) = await Node.LocalExecutor.ExecuteAsync(sql);
                return success;
            }
            else
            {
                var abort = new Message() { Type = MessageType.Abort, FromId = Node.Id, ToId = 0, Payload = sql };
                abort.Checksum = Checksum.Compute(abort.Payload);
                await Node.BroadcastAsync(abort);
                return false;
            }
        }
    }
}
