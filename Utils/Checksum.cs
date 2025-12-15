namespace MysqlDistributedMiddleware.Utils
{
    public class Checksum
    {
        static readonly uint[] table = CreateTable();

        public static uint[] CreateTable()
        {
            const uint poly = 0xEDB88320;
            var table = new uint[256];

            for (uint i = 0; i < 256; i++)
            {
                uint crc = i;
                for (int j = 0; j < 8; j++)
                    crc = (crc & 1) != 0 ? (poly ^ (crc >> 1)) : (crc >> 1);
                table[i] = crc;
            }

            return table;
        }

        public static uint Compute(string value)
        {
            var bytes = System.Text.Encoding.UTF8.GetBytes(value);
            uint crc = 0xFFFFFFFF;
            foreach (var b in bytes) crc = (crc >> 8) ^ table[(crc ^ b) & 0xFF];
            return crc ^ 0xFFFFFFFF;
        }
    }
}

// https://www.sunshine2k.de/coding/javascript/crc/crc_js.html
// https://github.com/Michaelangel007/crc32?tab=readme-ov-file
