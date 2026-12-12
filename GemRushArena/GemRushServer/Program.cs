using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using MongoDB.Bson;
using MongoDB.Driver;
using MySqlConnector;
using StackExchange.Redis;

namespace GemRushServer;

// ==========================================
// 1. 설정 및 데이터 모델
// ==========================================
public class DbSettings
{
    public string MySqlConnection { get; set; } = "Server=localhost;Port=3306;Database=gemrush_game;Uid=root;Pwd=1234;";
    public string RedisConnection { get; set; } = "127.0.0.1:6379";
    public string MongoConnection { get; set; } = "mongodb://127.0.0.1:27017";
    public string MongoDatabase { get; set; } = "gemrush";
}

public class PlayerState
{
    public int Id { get; set; }
    public string Nickname { get; set; } = "";
    public int X { get; set; } = 5;
    public int Y { get; set; } = 5;
    public int Score { get; set; }
    public int StunTicks { get; set; }
    public long LastMoveTick { get; set; }
    public long LastDashTick { get; set; } = -1000;
    public uint LastUdpSeq { get; set; }
    public TcpClient? Tcp { get; set; }
    public NetworkStream? Stream { get; set; }
    public IPEndPoint? UdpEndPoint { get; set; }
}

public class ArenaItem
{
    public int ItemId { get; set; }
    public string Type { get; set; } = "coin"; // coin(+1), gem(+5), bomb(-3 & stun)
    public int X { get; set; }
    public int Y { get; set; }
}

public record MatchEvent(long Tick, string Type, string Player, string Detail);

public record MatchSummary(
    string MatchId,
    DateTime EndedAt,
    List<PlayerResultRecord> Results,
    List<MatchEvent> Events
);

public record PlayerResultRecord(string Nickname, int Score, int Rank);

// ==========================================
// 2. 3대 DB 연동 매니저 (미실행 시 로컬 파일 백업 자동 전환)
// ==========================================
public class DatabaseManager
{
    private readonly DbSettings _settings;
    private readonly Channel<MatchSummary> _saveQueue = Channel.CreateUnbounded<MatchSummary>();
    private IDatabase? _redis;
    private IMongoCollection<BsonDocument>? _mongoLogs;
    private bool _mysqlAvailable;

    public DatabaseManager(DbSettings settings)
    {
        _settings = settings;
    }

    public async Task InitializeAsync()
    {
        // MySQL 확인
        try
        {
            await using var conn = new MySqlConnection(_settings.MySqlConnection);
            await conn.OpenAsync();
            _mysqlAvailable = true;
            Console.WriteLine("[DB] MySQL 연결 성공 (localhost:3306)");
        }
        catch (Exception ex)
        {
            _mysqlAvailable = false;
            Console.WriteLine($"[DB] MySQL 미연결 -> 로컬 백업 모드로 동작 ({ex.Message})");
        }

        // Redis 확인
        try
        {
            var mux = await ConnectionMultiplexer.ConnectAsync(_settings.RedisConnection + ",abortConnect=false,connectTimeout=1000");
            if (mux.IsConnected)
            {
                _redis = mux.GetDatabase();
                Console.WriteLine("[DB] Redis 연결 성공 (127.0.0.1:6379)");
            }
        }
        catch
        {
            Console.WriteLine("[DB] Redis 미연결 -> 메모리 랭킹 모드로 동작");
        }

        // MongoDB 확인
        try
        {
            var client = new MongoClient(new MongoClientSettings
            {
                Server = new MongoServerAddress("127.0.0.1", 27017),
                ServerSelectionTimeout = TimeSpan.FromSeconds(1)
            });
            var db = client.GetDatabase(_settings.MongoDatabase);
            await db.RunCommandAsync((Command<BsonDocument>)"{ping:1}");
            _mongoLogs = db.GetCollection<BsonDocument>("match_logs");
            Console.WriteLine("[DB] MongoDB 연결 성공 (127.0.0.1:27017)");
        }
        catch
        {
            Console.WriteLine("[DB] MongoDB 미연결 -> 로컬 JSON 로그 모드로 동작");
        }

        _ = Task.Run(ProcessSaveQueueAsync);
    }

    public void EnqueueMatchResult(MatchSummary summary)
    {
        _saveQueue.Writer.TryWrite(summary);
    }

    private async Task ProcessSaveQueueAsync()
    {
        await foreach (var match in _saveQueue.Reader.ReadAllAsync())
        {
            await SaveToMySqlAsync(match);
            await UpdateRedisRankingAsync(match);
            await SaveToMongoAsync(match);
        }
    }

    private async Task SaveToMySqlAsync(MatchSummary match)
    {
        if (!_mysqlAvailable) return;
        try
        {
            await using var conn = new MySqlConnection(_settings.MySqlConnection);
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            var insertMatch = new MySqlCommand(
                "INSERT INTO matches (match_uuid, ended_at) VALUES (@uuid, @ended);", conn, tx);
            insertMatch.Parameters.AddWithValue("@uuid", match.MatchId);
            insertMatch.Parameters.AddWithValue("@ended", match.EndedAt);
            await insertMatch.ExecuteNonQueryAsync();
            long matchDbId = insertMatch.LastInsertedId;

            foreach (var r in match.Results)
            {
                var upsertPlayer = new MySqlCommand(
                    @"INSERT INTO players (nickname, best_score, total_games)
                      VALUES (@nick, @score, 1)
                      ON DUPLICATE KEY UPDATE
                        best_score = GREATEST(best_score, @score),
                        total_games = total_games + 1;", conn, tx);
                upsertPlayer.Parameters.AddWithValue("@nick", r.Nickname);
                upsertPlayer.Parameters.AddWithValue("@score", r.Score);
                await upsertPlayer.ExecuteNonQueryAsync();

                var insertResult = new MySqlCommand(
                    @"INSERT INTO match_results (match_id, nickname, score, player_rank)
                      VALUES (@mid, @nick, @score, @rank);", conn, tx);
                insertResult.Parameters.AddWithValue("@mid", matchDbId);
                insertResult.Parameters.AddWithValue("@nick", r.Nickname);
                insertResult.Parameters.AddWithValue("@score", r.Score);
                insertResult.Parameters.AddWithValue("@rank", r.Rank);
                await insertResult.ExecuteNonQueryAsync();
            }

            await tx.CommitAsync();
            Console.WriteLine($"[MySQL] 트랜잭션 저장 완료: Match={match.MatchId}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[MySQL 오류] {ex.Message}");
        }
    }

    private async Task UpdateRedisRankingAsync(MatchSummary match)
    {
        if (_redis == null) return;
        try
        {
            const string key = "gr:rank:best";
            foreach (var r in match.Results)
            {
                var prev = await _redis.SortedSetScoreAsync(key, r.Nickname);
                if (!prev.HasValue || r.Score > prev.Value)
                {
                    await _redis.SortedSetAddAsync(key, r.Nickname, r.Score);
                }
            }
            Console.WriteLine("[Redis] Sorted Set 랭킹 갱신 완료");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Redis 오류] {ex.Message}");
        }
    }

    public async Task<List<string>> GetTopRankingsAsync(Dictionary<string, int> memoryFallback)
    {
        var list = new List<string>();
        if (_redis != null)
        {
            try
            {
                var entries = await _redis.SortedSetRangeByRankWithScoresAsync("gr:rank:best", 0, 4, Order.Descending);
                int rank = 1;
                foreach (var e in entries)
                {
                    list.Add($"{rank}위 {e.Element} ({(int)e.Score}점)");
                    rank++;
                }
                if (list.Count > 0) return list;
            }
            catch { }
        }

        return memoryFallback
            .OrderByDescending(kv => kv.Value)
            .Take(5)
            .Select((kv, idx) => $"{idx + 1}위 {kv.Key} ({kv.Value}점)")
            .ToList();
    }

    private async Task SaveToMongoAsync(MatchSummary match)
    {
        if (_mongoLogs != null)
        {
            try
            {
                var doc = new BsonDocument
                {
                    { "matchId", match.MatchId },
                    { "endedAt", match.EndedAt },
                    { "players", new BsonArray(match.Results.Select(p => new BsonDocument
                        {
                            { "nickname", p.Nickname },
                            { "score", p.Score },
                            { "rank", p.Rank }
                        }))
                    },
                    { "events", new BsonArray(match.Events.Select(e => new BsonDocument
                        {
                            { "tick", e.Tick },
                            { "type", e.Type },
                            { "player", e.Player },
                            { "detail", e.Detail }
                        }))
                    }
                };
                await _mongoLogs.InsertOneAsync(doc);
                Console.WriteLine($"[MongoDB] 판 로그 문서 저장 완료: {match.MatchId}");
                return;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[MongoDB 오류] {ex.Message}");
            }
        }

        // MongoDB 미연결 시 로컬 JSON 백업 저장
        Directory.CreateDirectory("logs");
        var json = JsonSerializer.Serialize(match, new JsonSerializerOptions { WriteIndented = true });
        await File.WriteAllTextAsync($"logs/match_{match.MatchId}.json", json);
        Console.WriteLine($"[LocalLog] 판 로그 저장 완료: logs/match_{match.MatchId}.json");
    }
}

// ==========================================
// 3. 메인 게임 서버 (TCP 7777 / UDP 7778 / 30Hz 틱 루프)
// ==========================================
public class Program
{
    private const int TcpPort = 7777;
    private const int UdpPort = 7778;
    private const int MapSize = 15;
    private const int RoundTicks = 30 * 45; // 45초 라운드 (30Hz)

    private static readonly ConcurrentDictionary<int, PlayerState> Players = new();
    private static readonly ConcurrentDictionary<int, ArenaItem> Items = new();
    private static readonly Dictionary<string, int> MemoryBestScores = new();
    private static readonly List<MatchEvent> CurrentEvents = new();
    private static readonly object GameLock = new();
    private static readonly Random Rng = new();

    private static int _nextPlayerId = 1;
    private static int _nextItemId = 1;
    private static long _tickCount;
    private static int _roundTickRemaining = RoundTicks;
    private static string _currentLeader = "";
    private static DatabaseManager _db = null!;
    private static UdpClient _udpServer = null!;

    public static async Task Main()
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.WriteLine("=== GEM RUSH ARENA SERVER (TCP 7777 / UDP 7778) ===");

        var settings = LoadSettings();
        _db = new DatabaseManager(settings);
        await _db.InitializeAsync();

        SpawnInitialItems();

        var tcpListener = new TcpListener(IPAddress.Any, TcpPort);
        tcpListener.Start();
        _udpServer = new UdpClient(UdpPort);

        _ = Task.Run(() => AcceptTcpClientsAsync(tcpListener));
        _ = Task.Run(ReceiveUdpLoopAsync);

        // 30Hz (33ms) 서버 권위 틱 루프
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(33));
        while (await timer.WaitForNextTickAsync())
        {
            await UpdateGameTickAsync();
        }
    }

    private static DbSettings LoadSettings()
    {
        if (File.Exists("dbsettings.json"))
        {
            try
            {
                var json = File.ReadAllText("dbsettings.json");
                return JsonSerializer.Deserialize<DbSettings>(json) ?? new DbSettings();
            }
            catch { }
        }
        return new DbSettings();
    }

    private static void SpawnInitialItems()
    {
        Items.Clear();
        for (int i = 0; i < 8; i++) SpawnOneItem();
    }

    private static void SpawnOneItem()
    {
        int roll = Rng.Next(100);
        string type = roll < 60 ? "coin" : (roll < 85 ? "gem" : "bomb");
        int id = Interlocked.Increment(ref _nextItemId);
        Items[id] = new ArenaItem
        {
            ItemId = id,
            Type = type,
            X = Rng.Next(0, MapSize),
            Y = Rng.Next(0, MapSize)
        };
    }

    // 길이 머리말(4바이트 Big-Endian) TCP 패킷 송신
    private static async Task SendTcpPacketAsync(PlayerState player, string message)
    {
        if (player.Stream == null || player.Tcp == null || !player.Tcp.Connected) return;
        try
        {
            byte[] payload = Encoding.UTF8.GetBytes(message);
            byte[] header = BitConverter.GetBytes(IPAddress.HostToNetworkOrder(payload.Length));
            byte[] packet = new byte[4 + payload.Length];
            Buffer.BlockCopy(header, 0, packet, 0, 4);
            Buffer.BlockCopy(payload, 0, packet, 4, payload.Length);
            await player.Stream.WriteAsync(packet);
        }
        catch { }
    }

    private static async Task BroadcastTcpAsync(string message)
    {
        foreach (var p in Players.Values)
        {
            await SendTcpPacketAsync(p, message);
        }
    }

    private static async Task AcceptTcpClientsAsync(TcpListener listener)
    {
        while (true)
        {
            var tcp = await listener.AcceptTcpClientAsync();
            _ = Task.Run(() => HandleTcpClientAsync(tcp));
        }
    }

    private static async Task HandleTcpClientAsync(TcpClient tcp)
    {
        int pid = Interlocked.Increment(ref _nextPlayerId);
        var player = new PlayerState
        {
            Id = pid,
            Nickname = $"Player{pid}",
            X = Rng.Next(1, MapSize - 1),
            Y = Rng.Next(1, MapSize - 1),
            Tcp = tcp,
            Stream = tcp.GetStream()
        };
        Players[pid] = player;
        Console.WriteLine($"[TCP 접속] ID={pid}");

        try
        {
            byte[] lenBuf = new byte[4];
            while (true)
            {
                int read = await ReadExactAsync(player.Stream, lenBuf, 4);
                if (read == 0) break;

                int bodyLen = IPAddress.NetworkToHostOrder(BitConverter.ToInt32(lenBuf, 0));
                if (bodyLen <= 0 || bodyLen > 4096) break;

                byte[] bodyBuf = new byte[bodyLen];
                if (await ReadExactAsync(player.Stream, bodyBuf, bodyLen) == 0) break;

                string cmd = Encoding.UTF8.GetString(bodyBuf);
                await ProcessTcpCommandAsync(player, cmd);
            }
        }
        catch { }
        finally
        {
            Players.TryRemove(pid, out _);
            tcp.Close();
            Console.WriteLine($"[TCP 퇴장] {player.Nickname}");
            await BroadcastTcpAsync($"SYS|{player.Nickname} 님이 퇴장했습니다.");
        }
    }

    private static async Task<int> ReadExactAsync(NetworkStream stream, byte[] buffer, int size)
    {
        int total = 0;
        while (total < size)
        {
            int n = await stream.ReadAsync(buffer.AsMemory(total, size - total));
            if (n == 0) return 0;
            total += n;
        }
        return total;
    }

    private static async Task ProcessTcpCommandAsync(PlayerState player, string cmd)
    {
        var parts = cmd.Split('|', 3);
        switch (parts[0])
        {
            case "LOGIN" when parts.Length >= 2:
                player.Nickname = parts[1].Trim();
                await SendTcpPacketAsync(player, $"WELCOME|{player.Id}|{player.Nickname}|{MapSize}");
                await BroadcastTcpAsync($"SYS|{player.Nickname} 님이 아레나에 입장했습니다!");
                break;

            case "CHAT" when parts.Length >= 2:
                await BroadcastTcpAsync($"CHAT|{player.Nickname}|{parts[1]}");
                break;

            case "RANK":
                var ranks = await _db.GetTopRankingsAsync(MemoryBestScores);
                string rankText = ranks.Count == 0 ? "기록 없음" : string.Join(" / ", ranks);
                await SendTcpPacketAsync(player, $"RANK|{rankText}");
                break;
        }
    }

    // UDP 이동 및 대시 검증 (서버 권위 판정 & 치팅 방어)
    private static async Task ReceiveUdpLoopAsync()
    {
        while (true)
        {
            try
            {
                var result = await _udpServer.ReceiveAsync();
                string msg = Encoding.UTF8.GetString(result.Buffer);
                // 형식: MOVE|playerId|seq|dx|dy|dash(0/1)
                var parts = msg.Split('|');
                if (parts.Length < 6 || parts[0] != "MOVE") continue;

                if (!int.TryParse(parts[1], out int pid)) continue;
                if (!Players.TryGetValue(pid, out var player)) continue;

                player.UdpEndPoint = result.RemoteEndPoint;

                uint seq = uint.Parse(parts[2]);
                if (seq <= player.LastUdpSeq) continue; // 오래된 역전 패킷 폐기
                player.LastUdpSeq = seq;

                int dx = Math.Clamp(int.Parse(parts[3]), -1, 1);
                int dy = Math.Clamp(int.Parse(parts[4]), -1, 1);
                bool wantDash = parts[5] == "1";

                lock (GameLock)
                {
                    if (player.StunTicks > 0) continue; // 폭탄 스턴 상태면 이동 불가

                    // 걸음 쿨타임 검증 (스피드핵 방어: 최소 3틱 간격)
                    if (_tickCount - player.LastMoveTick < 3) continue;

                    int step = 1;
                    // 대시 쿨타임 검증 (5초 = 150틱)
                    if (wantDash && _tickCount - player.LastDashTick >= 150)
                    {
                        step = 3;
                        player.LastDashTick = _tickCount;
                        CurrentEvents.Add(new MatchEvent(_tickCount, "dash", player.Nickname, $"({player.X},{player.Y})"));
                    }

                    player.X = Math.Clamp(player.X + dx * step, 0, MapSize - 1);
                    player.Y = Math.Clamp(player.Y + dy * step, 0, MapSize - 1);
                    player.LastMoveTick = _tickCount;

                    CheckItemCollision(player);
                }
            }
            catch { }
        }
    }

    private static void CheckItemCollision(PlayerState player)
    {
        foreach (var kv in Items)
        {
            var item = kv.Value;
            if (item.X == player.X && item.Y == player.Y)
            {
                if (!Items.TryRemove(kv.Key, out _)) continue;

                if (item.Type == "coin")
                {
                    player.Score += 1;
                    CurrentEvents.Add(new MatchEvent(_tickCount, "pickup", player.Nickname, "coin(+1)"));
                }
                else if (item.Type == "gem")
                {
                    player.Score += 5;
                    CurrentEvents.Add(new MatchEvent(_tickCount, "pickup", player.Nickname, "gem(+5)"));
                }
                else if (item.Type == "bomb")
                {
                    player.Score = Math.Max(0, player.Score - 3);
                    player.StunTicks = 45; // 1.5초 스턴
                    CurrentEvents.Add(new MatchEvent(_tickCount, "bomb", player.Nickname, "bomb(-3, stun)"));
                }

                SpawnOneItem();
                break;
            }
        }
    }

    private static async Task UpdateGameTickAsync()
    {
        _tickCount++;
        string? newLeaderAlert = null;
        MatchSummary? endedSummary = null;
        string statePacket;

        lock (GameLock)
        {
            foreach (var p in Players.Values)
            {
                if (p.StunTicks > 0) p.StunTicks--;
            }

            // 선두 변경 감지
            var top = Players.Values.OrderByDescending(p => p.Score).FirstOrDefault();
            if (top != null && top.Score > 0 && top.Nickname != _currentLeader)
            {
                _currentLeader = top.Nickname;
                newLeaderAlert = $"LEAD|선두 변경! 현재 1위: {_currentLeader} ({top.Score}점)";
                CurrentEvents.Add(new MatchEvent(_tickCount, "lead", _currentLeader, $"score={top.Score}"));
            }

            // 라운드 타이머 감소
            _roundTickRemaining--;
            if (_roundTickRemaining <= 0)
            {
                endedSummary = FinalizeRound();
                _roundTickRemaining = RoundTicks;
                _currentLeader = "";
                SpawnInitialItems();
            }

            // UDP 상태 스냅샷 직렬화
            var pStr = string.Join(";", Players.Values.Select(p => $"{p.Id}:{p.Nickname}:{p.X}:{p.Y}:{p.Score}:{p.StunTicks}"));
            var iStr = string.Join(";", Items.Values.Select(i => $"{i.ItemId}:{i.Type}:{i.X}:{i.Y}"));
            int secLeft = Math.Max(0, _roundTickRemaining / 30);
            statePacket = $"STATE|{secLeft}|{pStr}|{iStr}";
        }

        // UDP 상태 브로드캐스트
        byte[] udpBytes = Encoding.UTF8.GetBytes(statePacket);
        foreach (var p in Players.Values)
        {
            if (p.UdpEndPoint != null)
            {
                try { await _udpServer.SendAsync(udpBytes, udpBytes.Length, p.UdpEndPoint); } catch { }
            }
        }

        if (newLeaderAlert != null)
        {
            await BroadcastTcpAsync(newLeaderAlert);
        }

        if (endedSummary != null)
        {
            _db.EnqueueMatchResult(endedSummary);
            string summaryLine = string.Join(", ", endedSummary.Results.Select(r => $"{r.Rank}위 {r.Nickname}({r.Score}점)"));
            await BroadcastTcpAsync($"ROUND_END|{summaryLine}");
            Console.WriteLine($"[라운드 종료] {summaryLine}");
        }
    }

    private static MatchSummary FinalizeRound()
    {
        var ranked = Players.Values
            .OrderByDescending(p => p.Score)
            .Select((p, idx) => new PlayerResultRecord(p.Nickname, p.Score, idx + 1))
            .ToList();

        foreach (var r in ranked)
        {
            if (!MemoryBestScores.TryGetValue(r.Nickname, out int prev) || r.Score > prev)
            {
                MemoryBestScores[r.Nickname] = r.Score;
            }
        }

        var summary = new MatchSummary(
            Guid.NewGuid().ToString("N")[..8],
            DateTime.Now,
            ranked,
            new List<MatchEvent>(CurrentEvents)
        );

        foreach (var p in Players.Values)
        {
            p.Score = 0;
            p.StunTicks = 0;
        }
        CurrentEvents.Clear();
        return summary;
    }
}
