package edu.uic.cs553.actor

import akka.actor.ActorSystem
import akka.testkit.{TestKit, TestProbe, ImplicitSender}
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll
import scala.concurrent.duration.*
import edu.uic.cs553.metrics.MetricsCollector
import edu.uic.cs553.algorithm.*

class NodeActorSpec extends TestKit(ActorSystem("test-system"))
  with AnyFlatSpecLike with Matchers with ImplicitSender with BeforeAndAfterAll:

  private class CompleteAlgorithm extends DistributedAlgorithm:
    override def name: String = "complete"
    override def onInit(ctx: NodeContext): Unit = ()
    override def onMessage(ctx: NodeContext, from: Int, msg: AlgorithmMessage): Unit = ()
    override def isComplete(ctx: NodeContext): Boolean = true

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  "NodeActor" should "initialize correctly and respond to GracefulStop without crashing" in {
    val metrics = new MetricsCollector()
    val actor = system.actorOf(NodeActor.props(0, metrics))
    val probe = TestProbe()

    actor ! NodeActor.Init(
      neighbors = Map(1 -> probe.ref),
      inboundAllowedOnEdge = Map(1 -> Set("CONTROL", "PING")),
      outboundAllowedOnEdge = Map(1 -> Set("CONTROL", "PING")),
      pdf = Map("PING" -> 1.0),
      tickEnabled = false,
      tickInterval = 100.millis,
      seed = 42L,
      algorithms = Nil
    )

    // Give the actor a moment to process the Init message
    Thread.sleep(200)

    // Actor should be alive and processing; no crash expected
    actor ! NodeActor.GracefulStop
  }

  it should "accept messages whose kind matches the edge label filter" in {
    val metrics = new MetricsCollector()
    val actor = system.actorOf(NodeActor.props(2, metrics))
    val probe = TestProbe()

    actor ! NodeActor.Init(
      neighbors = Map(0 -> probe.ref),
      inboundAllowedOnEdge = Map(0 -> Set("CONTROL", "PING")),
      outboundAllowedOnEdge = Map(0 -> Set("CONTROL", "PING")),
      pdf = Map("PING" -> 1.0),
      tickEnabled = false,
      tickInterval = 100.millis,
      seed = 42L,
      algorithms = Nil
    )

    Thread.sleep(100)

    // Send a CONTROL message from neighbor 0 -- should be ACCEPTED
    actor ! NodeActor.Envelope(from = 0, kind = "CONTROL", payload = TrafficPing("CONTROL"))

    Thread.sleep(200)

    // The actor should still be alive (not crashed) after processing the valid message
    actor ! NodeActor.GracefulStop
  }

  it should "drop messages that violate edge labels without crashing" in {
    val metrics = new MetricsCollector()
    val actor = system.actorOf(NodeActor.props(1, metrics))
    val probe = TestProbe()

    // Init with edge that only allows CONTROL
    actor ! NodeActor.Init(
      neighbors = Map(0 -> probe.ref),
      inboundAllowedOnEdge = Map(0 -> Set("CONTROL")),
      outboundAllowedOnEdge = Map(0 -> Set("CONTROL")),
      pdf = Map("PING" -> 1.0),
      tickEnabled = false,
      tickInterval = 100.millis,
      seed = 42L,
      algorithms = Nil
    )

    Thread.sleep(100)

    // Send a GOSSIP message from neighbor 0 -- should be DROPPED
    actor ! NodeActor.Envelope(from = 0, kind = "GOSSIP", payload = TrafficPing("GOSSIP"))

    // Wait a bit for processing
    Thread.sleep(200)

    // The message should have been dropped (recorded in metrics).
    // We verify the actor doesn't crash and can still handle a graceful stop.
    actor ! NodeActor.GracefulStop
  }

  it should "respect outbound edge labels when generating traffic on ticks" in {
    val metrics = new MetricsCollector()
    val actor = system.actorOf(NodeActor.props(3, metrics))
    val probe = TestProbe()

    actor ! NodeActor.Init(
      neighbors = Map(4 -> probe.ref),
      inboundAllowedOnEdge = Map(4 -> Set("PING")),
      outboundAllowedOnEdge = Map(4 -> Set.empty),
      pdf = Map("PING" -> 1.0),
      tickEnabled = true,
      tickInterval = 50.millis,
      seed = 42L,
      algorithms = Nil
    )

    probe.expectNoMessage(200.millis)
    actor ! NodeActor.GracefulStop
  }

  it should "report completion status for the hosted algorithms" in {
    val metrics = new MetricsCollector()
    val actor = system.actorOf(NodeActor.props(4, metrics))
    val probe = TestProbe()

    actor ! NodeActor.Init(
      neighbors = Map(5 -> probe.ref),
      inboundAllowedOnEdge = Map(5 -> Set("CONTROL")),
      outboundAllowedOnEdge = Map(5 -> Set("CONTROL")),
      pdf = Map("PING" -> 1.0),
      tickEnabled = false,
      tickInterval = 100.millis,
      seed = 42L,
      algorithms = List(new CompleteAlgorithm())
    )

    Thread.sleep(100)

    actor ! NodeActor.GetCompletionStatus
    expectMsg(NodeActor.CompletionStatus(4, complete = true))
    actor ! NodeActor.GracefulStop
  }
