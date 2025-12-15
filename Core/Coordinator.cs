namespace MysqlDistributedMiddleware.Core
{
    public class Coordinator(Node node)
    {
        private readonly TwoPhaseCommit Commit = new(node);

        public async Task<bool> HandleWriteAsync(string sql){
            Console.WriteLine("[Coordinator] Coordenando commit: " + sql);
            return await Commit.CoordinateCommitAsync(sql);
        }
    }
}
