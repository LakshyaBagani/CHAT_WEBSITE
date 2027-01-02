package bkexp;

import bkexp.v1.*;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ListLedgersResult;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.api.WriteHandle;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.zookeeper.AsyncCallback;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bridge lets a Go program use the official BookKeeper client. One process stays
 * up for all calls. It never answers before BookKeeper has confirmed, and it
 * decides nothing by itself.
 */
public final class Bridge extends LedgersGrpc.LedgersImplBase {
  private static final Logger log = LoggerFactory.getLogger(Bridge.class);
  private static final byte[] PASSWORD = new byte[0];
  private static final long READ_BYTES = 4 << 20; // of one ledger, read at once
  private static final int CHUNK = 1 << 20; // bytes in one answer of Read
  private static final int OPEN_READERS = 256;
  private static final int MOST_ENTRY = 1 << 20; // no entry of our callers is bigger
  private static final int LEAST_ENTRY = 64 << 10; // to begin with

  /** Bytes of all reads together that can be in memory: read, or on their way to a caller. */
  private final int budgetBytes = number("BRIDGE_READ_BYTES", 96 << 20);
  private final Semaphore budget = new Semaphore(budgetBytes, true);

  private final int ensemble = number("BK_ENSEMBLE", 3);
  private final int writeQuorum = number("BK_WRITE_QUORUM", 3);
  private final int ackQuorum = number("BK_ACK_QUORUM", 2);
  private final long mostBytes = number("BRIDGE_APPEND_BYTES", 32 << 20); // of one ledger, on their way

  private final BookKeeper bk;
  private final BookKeeperAdmin admin;
  private final Nodes nodes;
  private final Map<Long, WriteHandle> writers = new ConcurrentHashMap<>();
  private final ExecutorService blocking = Executors.newCachedThreadPool();
  private final Map<Long, CompletableFuture<ReadHandle>> readers =
      new LinkedHashMap<>(16, .75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, CompletableFuture<ReadHandle>> e) {
          if (size() <= OPEN_READERS) {
            return false;
          }
          e.getValue().thenAccept(ReadHandle::closeAsync);
          return true;
        }
      };

  private Bridge(BookKeeper bk, Nodes nodes) {
    this.bk = bk;
    this.nodes = nodes;
    this.admin = new BookKeeperAdmin(bk, new ClientConfiguration());
  }

  private static int number(String name, int otherwise) {
    String text = System.getenv(name);
    return text == null || text.isEmpty() ? otherwise : Integer.parseInt(text);
  }

  private static String text(String name) {
    String text = System.getenv(name);
    if (text == null || text.isEmpty()) {
      throw new IllegalArgumentException(name + " is not set");
    }
    return text;
  }

  public static void main(String[] args) throws Exception {
    ClientConfiguration conf = new ClientConfiguration();
    conf.setMetadataServiceUri(text("BK_METADATA_URI"));
    conf.setZkTimeout(10_000);
    // The default lets through 5,000 entries a second, reads and writes together, and
    // then holds up the thread. Our callers limit what is on its way by themselves.
    conf.setThrottleValue(number("BRIDGE_THROTTLE", 0));
    // Two of three bookies confirm an entry, so our callers do not see how much still
    // waits for a slow third one. Wait for room there before more is sent.
    conf.setWaitTimeoutOnBackpressureMillis(number("BRIDGE_BACKPRESSURE_MS", 1000));
    conf.setAddEntryTimeout(5);
    conf.setReadEntryTimeout(5);
    conf.setNumWorkerThreads(number("BRIDGE_WORKERS", 4));
    conf.setNumIOThreads(number("BRIDGE_IO_THREADS", 4));
    conf.setNettyMaxFrameSizeBytes(8 << 20);
    BookKeeper bk = new BookKeeper(conf);
    Bridge bridge = new Bridge(bk, new Nodes(text("ZK_SERVERS")));
    int port = number("BRIDGE_PORT", 9500);
    var server =
        NettyServerBuilder.forPort(port)
            .addService(bridge)
            .maxInboundMessageSize(16 << 20)
            .permitKeepAliveTime(5, TimeUnit.SECONDS)
            .permitKeepAliveWithoutCalls(true)
            .build()
            .start();
    log.info("bridge listens on {}, ensemble {}, write quorum {}, ack quorum {}",
        port, bridge.ensemble, bridge.writeQuorum, bridge.ackQuorum);
    Runtime.getRuntime().addShutdownHook(new Thread(server::shutdownNow));
    server.awaitTermination();
  }

  // ---- errors

  private static Throwable cause(Throwable t) {
    while ((t instanceof CompletionException || t instanceof java.util.concurrent.ExecutionException)
        && t.getCause() != null) {
      t = t.getCause();
    }
    return t;
  }

  private static RuntimeException status(Throwable thrown) {
    Throwable t = cause(thrown);
    Status s = Status.UNAVAILABLE;
    if (t instanceof BKException e) {
      switch (e.getCode()) {
        case BKException.Code.LedgerFencedException:
        case BKException.Code.LedgerClosedException:
        case BKException.Code.MetadataVersionException:
          s = Status.FAILED_PRECONDITION;
          break;
        case BKException.Code.NoSuchLedgerExistsException:
        case BKException.Code.NoSuchLedgerExistsOnMetadataServerException:
        case BKException.Code.NoSuchEntryException:
          s = Status.NOT_FOUND;
          break;
        default:
      }
      return s.withDescription(BKException.getMessage(e.getCode())).asRuntimeException();
    }
    if (t instanceof KeeperException.BadVersionException || t instanceof KeeperException.NodeExistsException) {
      s = Status.FAILED_PRECONDITION;
    } else if (t instanceof KeeperException.NoNodeException) {
      s = Status.NOT_FOUND;
    }
    return s.withDescription(String.valueOf(t)).asRuntimeException();
  }

  private static <T, R> void answer(
      CompletableFuture<T> f, StreamObserver<R> out, java.util.function.Function<T, R> reply) {
    f.whenComplete((v, err) -> {
      try {
        if (err != null) {
          out.onError(status(err));
          return;
        }
        out.onNext(reply.apply(v));
        out.onCompleted();
      } catch (RuntimeException gone) {
        log.debug("the caller is gone", gone);
      }
    });
  }

  // ---- ledgers

  @Override
  public void create(CreateRequest request, StreamObserver<CreateReply> out) {
    Map<String, byte[]> labels = new HashMap<>();
    request.getLabelsMap().forEach((k, v) -> labels.put(k, v.getBytes(StandardCharsets.UTF_8)));
    answer(
        bk.newCreateLedgerOp()
            .withEnsembleSize(ensemble)
            .withWriteQuorumSize(writeQuorum)
            .withAckQuorumSize(ackQuorum)
            .withDigestType(DigestType.CRC32C)
            .withPassword(PASSWORD)
            .withCustomMetadata(labels)
            .execute(),
        out,
        w -> {
          writers.put(w.getId(), w);
          return CreateReply.newBuilder().setLedger(w.getId()).build();
        });
  }

  @Override
  public StreamObserver<AppendRequest> append(StreamObserver<AppendReply> observer) {
    return new Appender((ServerCallStreamObserver<AppendReply>) observer);
  }

  /** Appender is one stream of entries to one ledger. */
  private final class Appender implements StreamObserver<AppendRequest>, Runnable {
    private final ServerCallStreamObserver<AppendReply> out;
    private WriteHandle ledger; // set by the first request

    // Guarded by this.
    private long confirmed = -1;
    private long told = -1;
    private long onTheirWay; // bytes
    private boolean waiting; // the next request is asked for when there is room
    private boolean telling;
    private boolean over;

    Appender(ServerCallStreamObserver<AppendReply> out) {
      this.out = out;
      out.disableAutoRequest();
      out.setOnCancelHandler(this::abandon);
      out.request(1);
    }

    @Override
    public void onNext(AppendRequest request) {
      if (ledger == null) {
        ledger = writers.get(request.getLedger());
        if (ledger == null) {
          fail(Status.NOT_FOUND.withDescription("this bridge does not write the ledger").asRuntimeException());
          return;
        }
      }
      for (ByteString entry : request.getEntriesList()) {
        int size = entry.size();
        synchronized (this) {
          onTheirWay += size;
        }
        ledger.appendAsync(entry.asReadOnlyByteBuffer()).whenComplete((id, err) -> done(size, id, err));
      }
      synchronized (this) {
        if (onTheirWay > mostBytes) {
          waiting = true;
          return;
        }
      }
      out.request(1);
    }

    private void done(int size, Long id, Throwable err) {
      boolean more = false;
      synchronized (this) {
        onTheirWay -= size;
        if (over) {
          return;
        }
        if (err == null) {
          confirmed = Math.max(confirmed, id); // BookKeeper answers in order
          if (!telling) {
            telling = true;
            blocking.execute(this);
          }
          if (waiting && onTheirWay <= mostBytes / 2) {
            waiting = false;
            more = true;
          }
        }
      }
      if (err != null) {
        fail(status(err));
      } else if (more) {
        out.request(1);
      }
    }

    /** Tells the caller how far it is. Answers that come together become one. */
    @Override
    public void run() {
      while (true) {
        synchronized (this) {
          if (over || confirmed == told) {
            telling = false;
            return;
          }
          told = confirmed;
          try {
            out.onNext(AppendReply.newBuilder().setLastEntry(told).build());
          } catch (RuntimeException gone) {
            over = true;
            return;
          }
        }
      }
    }

    private synchronized void fail(RuntimeException err) {
      if (over) {
        return;
      }
      over = true;
      try {
        if (confirmed > told) {
          out.onNext(AppendReply.newBuilder().setLastEntry(confirmed).build());
        }
        out.onError(err);
      } catch (RuntimeException gone) {
        log.debug("the caller is gone", gone);
      }
    }

    @Override
    public void onError(Throwable t) {
      abandon();
    }

    /** The caller is gone. Whoever goes on has to recover the ledger anyway. */
    private void abandon() {
      synchronized (this) {
        over = true;
      }
      if (ledger != null && writers.remove(ledger.getId(), ledger)) {
        ledger.closeAsync();
      }
    }

    @Override
    public void onCompleted() {
      synchronized (this) {
        if (over) {
          return;
        }
        over = true;
        out.onCompleted();
      }
    }
  }

  @Override
  public void close(LedgerRequest request, StreamObserver<LedgerState> out) {
    WriteHandle w = writers.get(request.getLedger());
    if (w == null) {
      out.onError(Status.NOT_FOUND.withDescription("this bridge does not write the ledger").asRuntimeException());
      return;
    }
    answer(w.closeAsync(), out, done -> {
      writers.remove(request.getLedger(), w);
      return LedgerState.newBuilder().setLastEntry(w.getLastAddConfirmed()).setLength(w.getLength()).build();
    });
  }

  @Override
  public void recover(LedgerRequest request, StreamObserver<LedgerState> out) {
    answer(
        bk.newOpenLedgerOp()
            .withLedgerId(request.getLedger())
            .withPassword(PASSWORD)
            .withDigestType(DigestType.CRC32C)
            .withRecovery(true)
            .execute(),
        out,
        r -> {
          LedgerState s = LedgerState.newBuilder().setLastEntry(r.getLastAddConfirmed()).setLength(r.getLength()).build();
          r.closeAsync();
          return s;
        });
  }

  /** A handle to read with. It never fences: only recover does. */
  private CompletableFuture<ReadHandle> reader(long ledger) {
    WriteHandle own = writers.get(ledger);
    if (own != null) {
      return CompletableFuture.completedFuture(own);
    }
    synchronized (readers) {
      CompletableFuture<ReadHandle> known = readers.get(ledger);
      if (known == null || known.isCompletedExceptionally()) {
        known = bk.newOpenLedgerOp()
            .withLedgerId(ledger)
            .withPassword(PASSWORD)
            .withDigestType(DigestType.CRC32C)
            .withRecovery(false)
            .execute();
        readers.put(ledger, known);
      }
      return known;
    }
  }

  /**
   * Share is the part of the budget that one call has. How big entries are is known only when
   * they are here, so it begins with the most that they can be. It goes back when the call is
   * over and its reads are too: an answer to a slow caller is still in memory.
   */
  private final class Share {
    private final ServerCallStreamObserver<?> out;
    private int held; // guarded by this, like the rest
    private boolean called = true;
    private boolean reading = true;

    /** Must be made before the call returns to gRPC, which takes handlers only until then. */
    Share(ServerCallStreamObserver<?> out) {
      this.out = out;
      out.setOnCancelHandler(this::callOver);
      out.setOnCloseHandler(this::callOver);
    }

    /** Takes the bytes if there is room and nobody waits. */
    synchronized boolean tryTake(int bytes) {
      if (budget.hasQueuedThreads() || !budget.tryAcquire(bytes)) {
        return false;
      }
      held = bytes;
      return true;
    }

    /** Waits for room, first come first served. It returns false if the caller has gone. */
    boolean take(int bytes) throws InterruptedException {
      while (!budget.tryAcquire(bytes, 5, TimeUnit.SECONDS)) {
        if (out.isCancelled()) {
          return false;
        }
      }
      synchronized (this) {
        held = bytes;
      }
      return true;
    }

    synchronized void shrinkTo(int bytes) {
      if (bytes < held) {
        budget.release(held - bytes);
        held = bytes;
      }
    }

    synchronized void readingOver() {
      reading = false;
      giveBack();
    }

    private synchronized void callOver() {
      called = false;
      giveBack();
    }

    private void giveBack() {
      if (!called && !reading) {
        budget.release(held);
        held = 0;
      }
    }
  }

  private void forget(long ledger) {
    CompletableFuture<ReadHandle> known;
    synchronized (readers) {
      known = readers.remove(ledger);
    }
    if (known != null) {
      known.thenAccept(ReadHandle::closeAsync);
    }
  }

  private static ByteString bytes(LedgerEntry e) {
    return UnsafeByteOperations.unsafeWrap(e.getEntryBytes()); // a copy of its own
  }

  @Override
  public void read(ReadRequest request, StreamObserver<ReadReply> observer) {
    var out = (ServerCallStreamObserver<ReadReply>) observer;
    var ready = new Semaphore(0);
    out.setOnReadyHandler(ready::release);
    var share = new Share(out);
    blocking.execute(() -> {
      try {
        // What is being read, and what has been sent but not taken yet.
        if (share.take(Math.min(budgetBytes, 2 * (int) READ_BYTES))) {
          readAll(request, out, ready);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } finally {
        share.readingOver();
      }
    });
  }

  private void readAll(ReadRequest request, ServerCallStreamObserver<ReadReply> out, Semaphore ready) {
      try (ReadHandle r = bk.newOpenLedgerOp()
          .withLedgerId(request.getLedger())
          .withPassword(PASSWORD)
          .withDigestType(DigestType.CRC32C)
          .withRecovery(false)
          .execute()
          .get()) {
        // Entries can be 100 bytes or 64 KB. As many are read at once as fit in READ_BYTES,
        // going by the size of the ones before.
        long most = 8, began = System.nanoTime(), reading = 0, batches = 0;
        for (long from = request.getFrom(); from <= request.getTo(); ) {
          long to = Math.min(request.getTo(), from + most - 1);
          ReadReply.Builder reply = ReadReply.newBuilder();
          int size = 0;
          long all = 0;
          // A sealed ledger is confirmed to its end. Of one that is still written, another
          // handle hears about the newest entries only with the entry after them, though
          // the writer already knows that they are saved.
          boolean heard = to <= r.getLastAddConfirmed();
          long t = System.nanoTime();
          try (LedgerEntries entries = heard ? r.read(from, to) : r.readUnconfirmed(from, to)) {
            reading += System.nanoTime() - t;
            batches++;
            for (LedgerEntry e : entries) {
              // Not e.getLength(): that is the size of the ledger up to this entry.
              ByteString data = bytes(e);
              reply.addEntries(Entry.newBuilder().setId(e.getEntryId()).setData(data));
              size += data.size();
              all += data.size();
              if (size > CHUNK) {
                send(out, ready, reply.build());
                reply = ReadReply.newBuilder();
                size = 0;
              }
            }
          }
          send(out, ready, reply.build());
          long average = Math.max(1, all / (to - from + 1));
          // At most 128: if small entries are followed by full ones of 64 KB, that is still
          // no more than the share that was taken for this call.
          most = Math.max(1, Math.min(Math.min(128, most * 4), READ_BYTES / average));
          from = to + 1;
        }
        long took = (System.nanoTime() - began) / 1_000_000;
        if (took > 500) {
          log.info("slow read of ledger {} to {}: {} ms, {} ms of it for the bookies, {} batches", request.getLedger(), request.getTo(), took, reading / 1_000_000, batches);
        }
        out.onCompleted();
      } catch (Exception e) {
        if (!out.isCancelled()) {
          out.onError(status(e));
        }
      }
  }

  private static void send(
      ServerCallStreamObserver<ReadReply> out, Semaphore ready, ReadReply reply)
      throws InterruptedException {
    while (!out.isReady() && !out.isCancelled()) {
      ready.tryAcquire(100, TimeUnit.MILLISECONDS);
    }
    if (out.isCancelled()) {
      throw new InterruptedException("the caller is gone");
    }
    out.onNext(reply);
  }

  @Override
  public void fetch(FetchRequest request, StreamObserver<ReadReply> observer) {
    var out = (ServerCallStreamObserver<ReadReply>) observer;
    var share = new Share(out);
    reader(request.getLedger()).whenComplete((r, err) -> {
      // Entries of one ledger are alike: rows of messages, or full frames of 512 KB.
      long average = err == null ? r.getLength() / Math.max(1, r.getLastAddConfirmed() + 1) : MOST_ENTRY;
      long each = Math.max(LEAST_ENTRY, Math.min(MOST_ENTRY, 4 * average));
      fetch(request, out, share, (int) Math.min(budgetBytes, request.getEntriesCount() * each));
    });
  }

  private void fetch(FetchRequest request, StreamObserver<ReadReply> out, Share share, int most) {
    if (share.tryTake(most)) {
      fetch(request, out, share);
      return;
    }
    blocking.execute(() -> {
      try {
        if (share.take(most)) {
          fetch(request, out, share);
          return;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      share.readingOver();
    });
  }

  private void fetch(FetchRequest request, StreamObserver<ReadReply> out, Share share) {
    var all = reader(request.getLedger()).thenCompose(r -> {
      List<CompletableFuture<Entry>> one = new ArrayList<>();
      for (long id : request.getEntriesList()) {
        // The caller knows from the answer to its append that the entry is saved.
        // The handle may not have heard of that yet.
        one.add(r.readUnconfirmedAsync(id, id).thenApply(entries -> {
          try (entries) {
            return Entry.newBuilder().setId(id).setData(bytes(entries.getEntry(id))).build();
          }
        }));
      }
      return CompletableFuture.allOf(one.toArray(new CompletableFuture[0])).thenApply(done -> {
        ReadReply.Builder reply = ReadReply.newBuilder();
        one.forEach(e -> reply.addEntries(e.join()));
        return reply.build();
      });
    });
    all.whenComplete((v, err) -> {
      if (err != null) {
        forget(request.getLedger()); // open it again next time
      } else {
        share.shrinkTo(v.getSerializedSize());
      }
      share.readingOver();
    });
    answer(all, out, reply -> reply);
  }

  @Override
  public void delete(LedgerRequest request, StreamObserver<DeleteReply> out) {
    forget(request.getLedger());
    CompletableFuture<Void> deleted =
        bk.newDeleteLedgerOp().withLedgerId(request.getLedger()).execute().handle((v, err) -> {
          if (err != null && !(cause(err) instanceof BKException.BKNoSuchLedgerExistsException)
              && !(cause(err) instanceof BKException.BKNoSuchLedgerExistsOnMetadataServerException)) {
            throw new CompletionException(cause(err));
          }
          return null;
        });
    answer(deleted, out, v -> DeleteReply.getDefaultInstance());
  }

  @Override
  public void list(ListRequest request, StreamObserver<ListReply> out) {
    blocking.execute(() -> {
      try (ListLedgersResult all = bk.newListLedgersOp().execute().get()) {
        ListReply.Builder reply = ListReply.newBuilder();
        for (long id : all.toIterable()) {
          LedgerMetadata m;
          try {
            m = bk.getLedgerMetadata(id).get();
          } catch (java.util.concurrent.ExecutionException gone) {
            continue; // deleted meanwhile
          }
          Map<String, String> labels = new HashMap<>();
          m.getCustomMetadata().forEach((k, v) -> labels.put(k, new String(v, StandardCharsets.UTF_8)));
          if (!labels.entrySet().containsAll(request.getLabelsMap().entrySet())) {
            continue;
          }
          var one = ListReply.Ledger.newBuilder()
              .setId(id).putAllLabels(labels).setSealed(m.isClosed()).setLength(m.getLength())
              .setWriteQuorum(m.getWriteQuorumSize()).setAckQuorum(m.getAckQuorumSize())
              .setEnsembles(m.getAllEnsembles().size());
          if (m.isClosed()) {
            one.setLastEntry(m.getLastEntryId());
          } else {
            WriteHandle own = writers.get(id); // what is saved so far
            one.setLastEntry(own == null ? -1 : own.getLastAddConfirmed());
          }
          m.getAllEnsembles().lastEntry().getValue().forEach(b -> one.addBookies(b.toString()));
          reply.addLedgers(one);
        }
        out.onNext(reply.build());
        out.onCompleted();
      } catch (Exception e) {
        out.onError(status(e));
      }
    });
  }

  @Override
  public void check(CheckRequest request, StreamObserver<CheckReply> out) {
    blocking.execute(() -> {
      try {
        CheckReply.Builder reply = CheckReply.newBuilder();
        for (BookieId b : admin.getAvailableBookies()) {
          reply.addWritable(b.toString());
        }
        for (BookieId b : admin.getReadOnlyBookies()) {
          reply.addReadOnly(b.toString());
        }
        out.onNext(reply.build());
        out.onCompleted();
      } catch (Exception e) {
        out.onError(status(e));
      }
    });
  }

  // ---- nodes

  @Override
  public void getNode(NodeRequest request, StreamObserver<Node> out) {
    blocking.execute(() -> {
      try {
        Node n = nodes.get(request.getPath());
        out.onNext(n);
        out.onCompleted();
      } catch (Exception e) {
        out.onError(status(e));
      }
    });
  }

  @Override
  public void putNode(PutNodeRequest request, StreamObserver<Node> out) {
    blocking.execute(() -> {
      try {
        Node n = nodes.put(request.getPath(), request.getData().toByteArray(), request.getVersion());
        out.onNext(n);
        out.onCompleted();
      } catch (Exception e) {
        out.onError(status(e));
      }
    });
  }

  /** Nodes is a connection to ZooKeeper that comes back after its session has expired. */
  private static final class Nodes {
    private final String servers;
    private ZooKeeper zk;

    Nodes(String servers) {
      this.servers = servers;
    }

    private synchronized ZooKeeper connected() throws Exception {
      if (zk != null && zk.getState().isAlive()) {
        return zk;
      }
      CountDownLatch up = new CountDownLatch(1);
      zk = new ZooKeeper(servers, 10_000, e -> {
        if (e.getState() == Watcher.Event.KeeperState.SyncConnected) {
          up.countDown();
        }
      });
      if (!up.await(10, TimeUnit.SECONDS)) {
        zk.close();
        zk = null;
        throw new KeeperException.ConnectionLossException();
      }
      return zk;
    }

    Node get(String path) throws Exception {
      ZooKeeper z = connected();
      CompletableFuture<Void> synced = new CompletableFuture<>();
      z.sync(path, (AsyncCallback.VoidCallback) (code, p, ctx) -> {
        if (code == KeeperException.Code.OK.intValue() || code == KeeperException.Code.NONODE.intValue()) {
          synced.complete(null);
        } else {
          synced.completeExceptionally(KeeperException.create(KeeperException.Code.get(code), p));
        }
      }, null);
      synced.get(10, TimeUnit.SECONDS);
      Stat stat = new Stat();
      byte[] data = z.getData(path, false, stat);
      return Node.newBuilder().setData(ByteString.copyFrom(data)).setVersion(stat.getVersion()).build();
    }

    Node put(String path, byte[] data, int version) throws Exception {
      ZooKeeper z = connected();
      if (version >= 0) {
        return Node.newBuilder().setVersion(z.setData(path, data, version).getVersion()).build();
      }
      for (int slash = path.indexOf('/', 1); slash > 0; slash = path.indexOf('/', slash + 1)) {
        try {
          z.create(path.substring(0, slash), new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        } catch (KeeperException.NodeExistsException there) {
          continue;
        }
      }
      z.create(path, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
      return Node.newBuilder().setVersion(0).build();
    }
  }
}
