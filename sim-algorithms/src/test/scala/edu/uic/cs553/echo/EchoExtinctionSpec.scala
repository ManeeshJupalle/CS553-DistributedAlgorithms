package edu.uic.cs553.echo

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import edu.uic.cs553.algorithm.*
import akka.actor.ActorRef
import scala.collection.mutable.ListBuffer

class EchoExtinctionSpec extends AnyFlatSpec with Matchers:

  // A mock NodeContext that records sent messages for verification
  class MockNodeContext(
    override val nodeId: Int,
    override val neighbors: Map[Int, ActorRef]
  ) extends NodeContext:
    val sentMessages: ListBuffer[(Int, AlgorithmMessage)] = ListBuffer.empty
    val logMessages: ListBuffer[String] = ListBuffer.empty
    val metrics: ListBuffer[(String, Double)] = ListBuffer.empty

    override def send(to: Int, msg: AlgorithmMessage): Unit =
      sentMessages += ((to, msg))

    override def broadcast(msg: AlgorithmMessage): Unit =
      neighbors.keys.foreach(nid => send(nid, msg))

    override def log(message: String): Unit =
      logMessages += message

    override def emitMetric(key: String, value: Double): Unit =
      metrics += ((key, value))

  // Use ActorRef.noSender as placeholder since we're not actually sending
  private val dummyRef = ActorRef.noSender

  "EchoExtinction" should "send Wave messages to all neighbors on init when initiator" in {
    val algo = new EchoExtinction(isInitiator = true)
    val ctx = new MockNodeContext(5, Map(1 -> dummyRef, 2 -> dummyRef, 3 -> dummyRef))

    algo.onInit(ctx)

    // Should have sent Wave(5, 5) to all 3 neighbors
    ctx.sentMessages.size shouldBe 3
    ctx.sentMessages.foreach { (to, msg) =>
      msg shouldBe a[EchoMsg.Wave]
      msg.asInstanceOf[EchoMsg.Wave].initiatorId shouldBe 5
      msg.asInstanceOf[EchoMsg.Wave].senderId shouldBe 5
    }
  }

  it should "not send any messages on init when non-initiator" in {
    val algo = new EchoExtinction(isInitiator = false)
    val ctx = new MockNodeContext(3, Map(0 -> dummyRef, 1 -> dummyRef))

    algo.onInit(ctx)

    ctx.sentMessages shouldBe empty
  }

  it should "join a wave and forward to non-sender neighbors when idle" in {
    val algo = new EchoExtinction(isInitiator = false)
    val ctx = new MockNodeContext(1, Map(0 -> dummyRef, 2 -> dummyRef, 3 -> dummyRef))

    algo.onInit(ctx)
    ctx.sentMessages.clear()

    // Receive a Wave from node 0 for wave initiated by node 5
    algo.onMessage(ctx, 0, EchoMsg.Wave(initiatorId = 5, senderId = 0))

    // Node 1 should forward Wave(5, 1) to neighbors 2 and 3 (not back to sender 0)
    val wavesForwarded = ctx.sentMessages.collect {
      case (to, w: EchoMsg.Wave) => (to, w)
    }
    wavesForwarded.size shouldBe 2
    wavesForwarded.foreach { (to, wave) =>
      Set(2, 3) should contain(to)
      wave.initiatorId shouldBe 5
      wave.senderId shouldBe 1
    }
  }

  it should "send immediate EchoReply when a leaf node joins a wave" in {
    // A leaf node has only one neighbor (the sender), so expectedEchoes=0
    // and it should immediately echo back to its parent
    val algo = new EchoExtinction(isInitiator = false)
    val ctx = new MockNodeContext(7, Map(4 -> dummyRef))

    algo.onInit(ctx)
    ctx.sentMessages.clear()

    algo.onMessage(ctx, 4, EchoMsg.Wave(initiatorId = 9, senderId = 4))

    // Node 7 is a leaf -- should echo back to parent (node 4) immediately
    val echoReplies = ctx.sentMessages.collect {
      case (to, e: EchoMsg.EchoReply) => (to, e)
    }
    echoReplies should not be empty
    echoReplies.head._1 shouldBe 4
    echoReplies.head._2.initiatorId shouldBe 9
  }

  it should "propagate the strongest wave in a 3-node chain" in {
    // Simulate: nodes 0, 1, 2 where 2 is the highest
    // Node 2 initiates, nodes 0 and 1 are non-initiators
    val algo0 = new EchoExtinction(isInitiator = true)
    val algo1 = new EchoExtinction(isInitiator = true)
    val algo2 = new EchoExtinction(isInitiator = true)

    val ctx0 = new MockNodeContext(0, Map(1 -> dummyRef))
    val ctx1 = new MockNodeContext(1, Map(0 -> dummyRef, 2 -> dummyRef))
    val ctx2 = new MockNodeContext(2, Map(1 -> dummyRef))

    // Init all nodes -- each starts its own wave
    algo0.onInit(ctx0)
    algo1.onInit(ctx1)
    algo2.onInit(ctx2)

    // Deliver Wave from node 2 to node 1 -- wave 2 is stronger than wave 1
    algo1.onMessage(ctx1, 2, EchoMsg.Wave(2, 2))

    // Node 1 should forward Wave(2, 1) to node 0
    val waveToZero = ctx1.sentMessages.collect {
      case (0, w: EchoMsg.Wave) if w.initiatorId == 2 => w
    }
    waveToZero should not be empty

    // Deliver that wave to node 0 -- wave 2 is stronger than wave 0
    algo0.onMessage(ctx0, 1, EchoMsg.Wave(2, 1))

    // Node 0 is a leaf in wave 2's tree, so it should echo back immediately
    val echoFromZero = ctx0.sentMessages.collect {
      case (1, e: EchoMsg.EchoReply) if e.initiatorId == 2 => e
    }
    echoFromZero should not be empty
  }
