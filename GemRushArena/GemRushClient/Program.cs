using System.Net;
using System.Net.Sockets;
using System.Text;

namespace GemRushClient;

public class Program
{
    private const string Host = "127.0.0.1";
    private const int TcpPort = 7777;
    private const int UdpPort = 7778;

    private static int _playerId;
    private static string _nickname = "";
    private static int _mapSize = 15;
    private static int _timeLeft = 45;
    private static uint _udpSeq = 1;

    private static readonly Dictionary<int, (string Nick, int X, int Y, int Score, int Stun)> Players = new();
    private static readonly List<(int Id, string Type, int X, int Y)> Items = new();
    private static readonly List<string> Logs = new();
    private static readonly object LockObj = new();

    private static NetworkStream? _tcpStream;
    private static UdpClient? _udpClient;
    private static IPEndPoint? _serverUdpEp;

    public static async Task Main()
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.Write("닉네임 입력 (예: 현호): ");
        _nickname = Console.ReadLine()?.Trim();
        if (string.IsNullOrWhiteSpace(_nickname)) _nickname = "Player";

        var tcp = new TcpClient();
        await tcp.ConnectAsync(Host, TcpPort);
        _tcpStream = tcp.GetStream();

        _udpClient = new UdpClient();
        _serverUdpEp = new IPEndPoint(IPAddress.Parse(Host), UdpPort);

        _ = Task.Run(ReceiveTcpLoopAsync);
        _ = Task.Run(ReceiveUdpLoopAsync);

        await SendTcpAsync($"LOGIN|{_nickname}");
        await SendTcpAsync("RANK");

        // UDP 최초 등록용 핑
        await SendMoveAsync(0, 0, false);

        Console.WriteLine("조작법: W A S D 이동 / Space 대시(쿨타임 5초) / /채팅내용 / /rank / Q 종료");
        await Task.Delay(500);

        while (true)
        {
            if (Console.KeyAvailable)
            {
                var key = Console.ReadKey(intercept: true);
                if (key.Key == ConsoleKey.Q) break;

                if (key.Key == ConsoleKey.T || key.Key == ConsoleKey.Enter)
                {
                    Console.Write("\n입력 (/rank 또는 채팅 메시지): ");
                    string? line = Console.ReadLine();
                    if (!string.IsNullOrWhiteSpace(line))
                    {
                        if (line.Trim().Equals("/rank", StringComparison.OrdinalIgnoreCase))
                            await SendTcpAsync("RANK");
                        else
                            await SendTcpAsync($"CHAT|{line.Trim()}");
                    }
                }
                else
                {
                    int dx = 0, dy = 0;
                    bool dash = false;
                    switch (key.Key)
                    {
                        case ConsoleKey.W: dy = -1; break;
                        case ConsoleKey.S: dy = 1; break;
                        case ConsoleKey.A: dx = -1; break;
                        case ConsoleKey.D: dx = 1; break;
                        case ConsoleKey.Spacebar:
                            dash = true;
                            dy = -1;
                            break;
                    }
                    if (dx != 0 || dy != 0 || dash)
                    {
                        await SendMoveAsync(dx, dy, dash);
                    }
                }
            }

            RenderArena();
            await Task.Delay(120);
        }
    }

    private static async Task SendTcpAsync(string msg)
    {
        if (_tcpStream == null) return;
        byte[] payload = Encoding.UTF8.GetBytes(msg);
        byte[] header = BitConverter.GetBytes(IPAddress.HostToNetworkOrder(payload.Length));
        byte[] packet = new byte[4 + payload.Length];
        Buffer.BlockCopy(header, 0, packet, 0, 4);
        Buffer.BlockCopy(payload, 0, packet, 4, payload.Length);
        await _tcpStream.WriteAsync(packet);
    }

    private static async Task SendMoveAsync(int dx, int dy, bool dash)
    {
        if (_udpClient == null || _serverUdpEp == null || _playerId == 0) return;
        uint seq = _udpSeq++;
        string pkt = $"MOVE|{_playerId}|{seq}|{dx}|{dy}|{(dash ? 1 : 0)}";
        byte[] data = Encoding.UTF8.GetBytes(pkt);
        await _udpClient.SendAsync(data, data.Length, _serverUdpEp);
    }

    private static async Task ReceiveTcpLoopAsync()
    {
        if (_tcpStream == null) return;
        byte[] lenBuf = new byte[4];
        while (true)
        {
            int r1 = await ReadExactAsync(_tcpStream, lenBuf, 4);
            if (r1 == 0) break;
            int len = IPAddress.NetworkToHostOrder(BitConverter.ToInt32(lenBuf, 0));
            byte[] body = new byte[len];
            int r2 = await ReadExactAsync(_tcpStream, body, len);
            if (r2 == 0) break;

            string msg = Encoding.UTF8.GetString(body);
            var parts = msg.Split('|', 4);
            lock (LockObj)
            {
                if (parts[0] == "WELCOME" && parts.Length >= 4)
                {
                    _playerId = int.Parse(parts[1]);
                    _mapSize = int.Parse(parts[3]);
                    AddLog($"입장 완료! 내 ID={_playerId}");
                }
                else if (parts[0] == "CHAT" && parts.Length >= 3)
                {
                    AddLog($"[{parts[1]}] {parts[2]}");
                }
                else if (parts[0] == "SYS" && parts.Length >= 2)
                {
                    AddLog($"[알림] {parts[1]}");
                }
                else if (parts[0] == "LEAD" && parts.Length >= 2)
                {
                    AddLog($"★ {parts[1]}");
                }
                else if (parts[0] == "RANK" && parts.Length >= 2)
                {
                    AddLog($"[랭킹] {parts[1]}");
                }
                else if (parts[0] == "ROUND_END" && parts.Length >= 2)
                {
                    AddLog($"[라운드 종료] {parts[1]}");
                }
            }
        }
    }

    private static async Task ReceiveUdpLoopAsync()
    {
        if (_udpClient == null) return;
        while (true)
        {
            var res = await _udpClient.ReceiveAsync();
            string msg = Encoding.UTF8.GetString(res.Buffer);
            var parts = msg.Split('|', 4);
            if (parts.Length < 4 || parts[0] != "STATE") continue;

            lock (LockObj)
            {
                _timeLeft = int.Parse(parts[1]);
                Players.Clear();
                if (!string.IsNullOrEmpty(parts[2]))
                {
                    foreach (var pStr in parts[2].Split(';', StringSplitOptions.RemoveEmptyEntries))
                    {
                        var f = pStr.Split(':');
                        if (f.Length >= 6)
                        {
                            Players[int.Parse(f[0])] = (
                                f[1],
                                int.Parse(f[2]),
                                int.Parse(f[3]),
                                int.Parse(f[4]),
                                int.Parse(f[5])
                            );
                        }
                    }
                }

                Items.Clear();
                if (!string.IsNullOrEmpty(parts[3]))
                {
                    foreach (var iStr in parts[3].Split(';', StringSplitOptions.RemoveEmptyEntries))
                    {
                        var f = iStr.Split(':');
                        if (f.Length >= 4)
                        {
                            Items.Add((int.Parse(f[0]), f[1], int.Parse(f[2]), int.Parse(f[3])));
                        }
                    }
                }
            }
        }
    }

    private static void AddLog(string text)
    {
        Logs.Add(text);
        if (Logs.Count > 5) Logs.RemoveAt(0);
    }

    private static void RenderArena()
    {
        lock (LockObj)
        {
            Console.SetCursorPosition(0, 0);
            Console.WriteLine($"=== GEM RUSH ARENA === 남은시간: {_timeLeft}초 | c=코인(+1) g=젬(+5) b=폭탄(-3/스턴) P=나");
            for (int y = 0; y < _mapSize; y++)
            {
                var sb = new StringBuilder();
                for (int x = 0; x < _mapSize; x++)
                {
                    var pl = Players.FirstOrDefault(kv => kv.Value.X == x && kv.Value.Y == y);
                    if (pl.Key != 0)
                    {
                        sb.Append(pl.Key == _playerId ? "P " : "O ");
                    }
                    else
                    {
                        var it = Items.FirstOrDefault(i => i.X == x && i.Y == y);
                        if (it.Id != 0)
                        {
                            char mark = it.Type == "coin" ? 'c' : (it.Type == "gem" ? 'g' : 'b');
                            sb.Append($"{mark} ");
                        }
                        else
                        {
                            sb.Append(". ");
                        }
                    }
                }
                Console.WriteLine(sb.ToString());
            }

            Console.WriteLine("--- 점수 현황 ---");
            foreach (var kv in Players.OrderByDescending(p => p.Value.Score))
            {
                string stunTxt = kv.Value.Stun > 0 ? $" [스턴 {kv.Value.Stun / 15 + 1}s]" : "";
                Console.WriteLine($"  {kv.Value.Nick}: {kv.Value.Score}점 ({kv.Value.X},{kv.Value.Y}){stunTxt}        ");
            }

            Console.WriteLine("--- 로그 (Enter: 채팅/랭킹, Q: 종료) ---");
            foreach (var l in Logs)
            {
                Console.WriteLine($"  {l,-70}");
            }
        }
    }

    private static async Task<int> ReadExactAsync(NetworkStream s, byte[] buf, int size)
    {
        int readTotal = 0;
        while (readTotal < size)
        {
            int n = await s.ReadAsync(buf.AsMemory(readTotal, size - readTotal));
            if (n == 0) return 0;
            readTotal += n;
        }
        return readTotal;
    }
}
