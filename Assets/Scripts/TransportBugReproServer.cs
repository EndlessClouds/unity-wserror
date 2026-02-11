using Unity.Burst;
using Unity.Collections;
using Unity.Jobs;
using Unity.Networking.Transport;
using Unity.Networking.Transport.Error;
using Unity.Networking.Transport.Utilities;
using UnityEngine;

public sealed class TransportBugReproServer : MonoBehaviour
{
    [Header("Endpoint")] [SerializeField] private ushort _port = 7777;

    public int AproxConnectionSlots = 30;

    private MultiNetworkDriver _driver;
    private NativeList<ConnState> _connections;
    private NetworkPipeline _networkPipeline;
    private MultiNetworkDriver.Concurrent _concurrent;

    private NativeReference<UnmanagedRateManager> _rateManager;

    private JobHandle _jobHandle;


    private void OnEnable()
    {
        CreateDriver();

        _connections = new(16, Allocator.Persistent);
        _rateManager = new(Allocator.Persistent);
        _rateManager.Value = new UnmanagedRateManager(30);
    }

    private void CreateDriver()
    {
        var settings = new NetworkSettings(Allocator.Temp);
        settings.WithNetworkConfigParameters(disconnectTimeoutMS: 5000, sendQueueCapacity: AproxConnectionSlots * 150,
            receiveQueueCapacity: AproxConnectionSlots * 150);
        settings.WithFragmentationStageParameters(4096 * 2);

        CreateDriverStatic(ref settings, out _driver, out NativeArray<NetworkDriver> drivers);

        var pipelineStages = new NativeList<NetworkPipelineStageId>(1, Allocator.Temp);
        pipelineStages.Add(NetworkPipelineStageId.Get<FragmentationPipelineStage>());
        _networkPipeline = _driver.CreatePipeline(pipelineStages.AsArray());

        var success = true;
        success &= BindAndListen(drivers[0], NetworkEndpoint.AnyIpv4.WithPort(_port));
        success &= BindAndListen(drivers[1], NetworkEndpoint.AnyIpv6.WithPort((ushort)(_port + 1)));
        success &= BindAndListen(drivers[2], NetworkEndpoint.AnyIpv4.WithPort((ushort)(_port + 2)));
        success &= BindAndListen(drivers[3], NetworkEndpoint.AnyIpv6.WithPort((ushort)(_port + 3)));

        if (success)
        {
            _concurrent = _driver.ToConcurrent();
        }
        else
        {
            _driver.Dispose();
            _driver = default;
        }
    }

    private static void CreateDriverStatic(ref NetworkSettings settings, out MultiNetworkDriver driver,
        out NativeArray<NetworkDriver> networkDrivers)
    {
        var udpDriver4 = NetworkDriver.Create(new UDPNetworkInterface(), settings);
        var udpDriver6 = NetworkDriver.Create(new UDPNetworkInterface(), settings);
        var wsDriver4 = NetworkDriver.Create(new WebSocketNetworkInterface(), settings);
        var wsDriver6 = NetworkDriver.Create(new WebSocketNetworkInterface(), settings);

        driver = MultiNetworkDriver.Create();
        driver.AddDriver(udpDriver4);
        driver.AddDriver(udpDriver6);
        driver.AddDriver(wsDriver4);
        driver.AddDriver(wsDriver6);

        networkDrivers = new NativeArray<NetworkDriver>(4, Allocator.Temp);
        networkDrivers[0] = udpDriver4;
        networkDrivers[1] = udpDriver6;
        networkDrivers[2] = wsDriver4;
        networkDrivers[3] = wsDriver6;
    }

    private static bool BindAndListen(NetworkDriver driver, NetworkEndpoint endpoint)
    {
        var bindResult = driver.Bind(endpoint);
        if (bindResult != 0)
        {
            var statusCode = (StatusCode)bindResult;
            Debug.LogError($"Couldn't bind driver {statusCode}");
            return false;
        }

        var result = driver.Listen();
        if (result != 0)
        {
            Debug.LogError($"Failed to listen on {endpoint.ToFixedString()} port {endpoint.Port}");
            return false;
        }

        return true;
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


    private void Update()
    {
        _jobHandle.Complete();
        _jobHandle = _driver.ScheduleUpdate(_jobHandle);
        _jobHandle = new ServerJob
        {
            Driver = _driver,
            Connections = _connections,
            RateManager = _rateManager,
            CurTime = Time.timeAsDouble,
            Pipeline = _networkPipeline,
        }.Schedule(_jobHandle);
    }

    private struct ConnState
    {
        public NetworkConnection Conn;
        public bool Disconnected;
    }

    [BurstCompile]
    private struct ServerJob : IJob
    {
        public MultiNetworkDriver Driver;
        public NativeList<ConnState> Connections;
        public NativeReference<UnmanagedRateManager> RateManager;
        public double CurTime;

        public NetworkPipeline Pipeline;

        public void Execute()
        {
            NetworkConnection newConnection;
            while ((newConnection = Driver.Accept()) != default)
            {
                Connections.Add(new ConnState
                {
                    Conn = newConnection,
                });
                Debug.Log($"Accepted new connection: {newConnection.ToFixedString()}");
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

            for (var index = Connections.Length - 1; index >= 0; index--)
            {
                ref var state = ref Connections.ElementAt(index);
                var curConnState = Driver.GetConnectionState(state.Conn);
                if (state.Disconnected || curConnState == NetworkConnection.State.Disconnected)
                {
                    Debug.Log($"Disconnected {state.Conn.ToFixedString()}");
                    Connections.RemoveAt(index);
                }
            }

            var rm = RateManager.Value;

            if (rm.ShouldTick(CurTime))
            {
                foreach (var connState in Connections)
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
                            Debug.LogError($"Server Failed to send {result}");
                        }
                    }
                }
            }

            RateManager.Value = rm;
        }
    }
}