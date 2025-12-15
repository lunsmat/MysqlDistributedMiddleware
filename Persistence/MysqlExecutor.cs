using MySql.Data.MySqlClient;

namespace MysqlDistributedMiddleware.Persistence
{
    public class MySqlExecutor(string connectionString)
    {
        private readonly string _connectionString = connectionString;

        public async Task<(bool success, string result)> ExecuteAsync(string sql)
        {
            try
            {
                using var connection = new MySqlConnection(_connectionString);
                await connection.OpenAsync();

                using var transaction = await connection.BeginTransactionAsync();
                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = sql;

                if (sql.TrimStart().StartsWith("SELECT", StringComparison.OrdinalIgnoreCase))
                {
                    using var reader = await command.ExecuteReaderAsync();
                    var stringBuilder = new System.Text.StringBuilder();

                    while (await reader.ReadAsync())
                    {
                        for (int i = 0; i < reader.FieldCount; i++) stringBuilder.Append(reader.GetValue(i)?.ToString() + (i + 1 < reader.FieldCount ? "|" : ""));
                        stringBuilder.AppendLine();
                    }

                    await reader.CloseAsync();

                    await transaction.CommitAsync();
                    return (true, stringBuilder.ToString());
                }
                else
                {
                    var affected = await command.ExecuteNonQueryAsync();
                    await transaction.CommitAsync();
                    return (true, affected.ToString());
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("[ERRO] Erro no MysqlDistributedMiddleware.Persistence.MysqlExecutor.ExecuteAsync");
                Console.WriteLine(ex);

                return (false, ex.Message);
            }
        }
    }
}
