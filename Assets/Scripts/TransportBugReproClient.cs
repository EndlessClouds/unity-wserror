using Unity.Burst;
using Unity.Collections;
using Unity.Jobs;
using Unity.Networking.Transport;
using Unity.Networking.Transport.Utilities;
using UnityEngine;

public sealed class TransportBugReproClient : MonoBehaviour
{
    private enum TransportProtocol
    {
        UDP,
        WebSocket
    }

    [Header("Server")] [SerializeField] private string _serverAddress = "127.0.0.1";
    [SerializeField] private ushort _port = 7777;
    [SerializeField] private TransportProtocol _protocol = TransportProtocol.UDP;

    [Header("Connections")] [SerializeField]
    private int _connectionCount = 1;

    private NetworkDriver _driver;
    private NativeList<ConnState> _connections;
    private NetworkEndpoint _endpoint;
    private NetworkPipeline _pipeline;
    private NativeReference<UnmanagedRateManager> _rateManager;

    private void OnEnable()
    {
        var settings = new NetworkSettings(Allocator.Temp);
        settings.WithNetworkConfigParameters(disconnectTimeoutMS: 5000, sendQueueCapacity: _connectionCount * 150,
            receiveQueueCapacity: _connectionCount * 150);
        settings.WithFragmentationStageParameters(payloadCapacity: 4096 * 2);
        var targetPort = _port;
        if (_protocol == TransportProtocol.WebSocket)
        {
            _driver = NetworkDriver.Create(new WebSocketNetworkInterface(), settings);
            targetPort += 2;
        }
        else
        {
            _driver = NetworkDriver.Create(new UDPNetworkInterface(), settings);
        }

        if (!NetworkEndpoint.TryParse(_serverAddress, targetPort, out _endpoint))
        {
            Debug.LogError($"[UTP Client] Invalid address '{_serverAddress}:{targetPort}'.");
            _driver.Dispose();
            return;
        }

        _pipeline = _driver.CreatePipeline(typeof(FragmentationPipelineStage));

        var capacity = Mathf.Max(1, _connectionCount);
        _connections = new(capacity, Allocator.Persistent);
        _rateManager = new(Allocator.Persistent);
        _rateManager.Value = new UnmanagedRateManager(30);
    }

    private void OnDisable()
    {
        _jobHandle.Complete();
        if (_driver.IsCreated)
        {
            _driver.Dispose();
        }

        if (_connections.IsCreated)
        {
            _connections.Dispose();
        }

        if (_rateManager.IsCreated)
        {
            _rateManager.Dispose();
        }
    }

    private JobHandle _jobHandle;

    private void Update()
    {
        _jobHandle.Complete();
        _jobHandle = _driver.ScheduleUpdate(_jobHandle);
        _jobHandle = new ClientJob
        {
            Driver = _driver,
            Connections = _connections,
            TargetConnCount = _connectionCount,
            Endpoint = _endpoint,
            Pipeline = _pipeline,
            RateManager = _rateManager,
        }.Schedule(_jobHandle);
    }


    private struct ConnState
    {
        public NetworkConnection Conn;
        public bool SentAuth;
        public bool IsFresh;
        public bool Disconnected;
    }


    [BurstCompile]
    private struct ClientJob : IJob
    {
        public NetworkDriver Driver;
        public NativeList<ConnState> Connections;

        public int TargetConnCount;

        public NetworkEndpoint Endpoint;

        public NetworkPipeline Pipeline;

        public NativeReference<UnmanagedRateManager> RateManager;

        public double CurrentTime;

        public void Execute()
        {
            while (Connections.Length < TargetConnCount)
            {
                var newConnection = Driver.Connect(Endpoint);
                Debug.Log($"Started connection: {newConnection.ToFixedString()}");
                Connections.Add(new ConnState
                {
                    Conn = newConnection,
                });
            }

            for (var index = 0; index < Connections.Length; index++)
            {
                ref var state = ref Connections.ElementAt(index);

                while (true)
                {
                    var eventType = Driver.PopEventForConnection(state.Conn, out _, out _);
                    if (eventType == NetworkEvent.Type.Empty)
                    {
                        break;
                    }

                    if (eventType == NetworkEvent.Type.Disconnect)
                    {
                        state.Disconnected = true;
                    }
                }
            }

            var rm = RateManager.Value;
            var shouldTick = rm.ShouldTick(CurrentTime);
            shouldTick = false;
            RateManager.Value = rm;

            for (var index = Connections.Length - 1; index >= 0; index--)
            {
                ref var connState = ref Connections.ElementAt(index);
                var curState = Driver.GetConnectionState(connState.Conn);

                if (!connState.SentAuth && curState is NetworkConnection.State.Connected)
                {
                    connState.SentAuth = true;
                    var begin = Driver.BeginSend(Pipeline, connState.Conn, out var writer);
                    if (begin == 0)
                    {
                        writer.WriteInt(321);
                        var str = new FixedString4096Bytes();
                        str.Length = 4093;
                        writer.WriteFixedString4096(str);
                        var end = Driver.EndSend(writer);
                        if (end < 0)
                        {
                            Debug.LogError($"Failed to send connection: {end}");
                        }
                    }
                    else
                    {
                        Debug.LogError($"failed to send connection: {begin}");
                    }
                }

                if (shouldTick && curState is NetworkConnection.State.Connected)
                {
                    var begin = Driver.BeginSend(Pipeline, connState.Conn, out var writer);
                    if (begin == 0)
                    {
                        writer.WriteInt(123);
                        writer.WriteInt(321);
                        writer.WriteRawBits(123, 7);
                        writer.WriteInt(123);
                        writer.WriteRawBits(7, 3);
                        var str = new FixedString4096Bytes();
                        str.Length = 4093;
                        writer.WriteFixedString4096(str);
                        var result = Driver.EndSend(writer);
                        if (result < 0)
                        {
                            Debug.LogError($"Client Failed to send {result}");
                        }
                    }
                    else
                    {
                        Debug.LogError($"Client failed to begin send {begin}");
                    }
                }


                if (curState is NetworkConnection.State.Disconnected || connState.Disconnected)
                {
                    Debug.Log($"Disconnected connection: {connState.Conn.ToFixedString()}");
                    Connections.RemoveAt(index);
                }
            }
        }
    }
}