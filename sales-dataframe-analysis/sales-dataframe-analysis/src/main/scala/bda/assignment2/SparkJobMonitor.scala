package bda.assignment2

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerStageCompleted, SparkListenerTaskEnd, StageInfo}

import scala.collection.mutable.ArrayBuffer

/**
 * Records what the Spark scheduler actually does - jobs, the stages of each job's DAG, which stages ran,
 * and how many bytes were shuffled - so the program can show evidence instead of claims.
 * Listener events arrive asynchronously, so [[sync]] waits until they have all been delivered.
 */
class SparkJobMonitor extends SparkListener {

  import SparkJobMonitor._

  private val lock         = new Object
  private val jobs         = ArrayBuffer.empty[JobRecord]
  private val completed    = ArrayBuffer.empty[Int]
  private var jobsEnded    = 0
  private var shuffleBytes = 0L

  override def onJobStart(e: SparkListenerJobStart): Unit = lock.synchronized { jobs += JobRecord(e.jobId, e.stageInfos) }
  override def onJobEnd(e: SparkListenerJobEnd): Unit     = lock.synchronized { jobsEnded += 1 }
  override def onStageCompleted(e: SparkListenerStageCompleted): Unit = lock.synchronized { completed += e.stageInfo.stageId }
  override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
    if (e.taskMetrics != null) lock.synchronized { shuffleBytes += e.taskMetrics.shuffleWriteMetrics.bytesWritten }

  def jobsStarted: Int         = lock.synchronized(jobs.size)
  def stagesCompleted: Int     = lock.synchronized(completed.size)
  def shuffleBytesWritten: Long = lock.synchronized(shuffleBytes)

  /** Waits until every started job has ended and no new events arrive for ~100 ms. */
  def sync(): Unit = {
    def snapshot = lock.synchronized((jobs.size, jobsEnded, completed.size, shuffleBytes))
    val deadline = System.currentTimeMillis() + 5000
    var last     = snapshot
    var stable   = 0
    while (stable < 5 && System.currentTimeMillis() < deadline) {
      Thread.sleep(20)
      val now = snapshot
      if (now == last && now._1 == now._2) stable += 1 else { stable = 0; last = now }
    }
  }

  /** Runs `body` and returns its result plus the stages of every job it launched. */
  def capture[T](body: => T): (T, Seq[StageView]) = {
    sync()
    val (jobsBefore, stagesBefore) = lock.synchronized((jobs.size, completed.size))
    val result = body
    sync()
    val views = lock.synchronized {
      val executed = completed.drop(stagesBefore).toSet
      jobs.drop(jobsBefore).flatMap { job =>
        val parentIds = job.stages.flatMap(_.parentIds).toSet
        job.stages.sortBy(_.stageId).map { st =>
          StageView(
            jobId    = job.jobId,
            stageId  = st.stageId,
            kind     = if (parentIds.contains(st.stageId)) "ShuffleMapStage" else "ResultStage",
            tasks    = st.numTasks,
            status   = if (executed.contains(st.stageId)) "EXECUTED" else "SKIPPED (reused)",
            callSite = st.name)
        }
      }
    }
    (result, views)
  }
}

object SparkJobMonitor {
  final case class JobRecord(jobId: Int, stages: Seq[StageInfo])
  final case class StageView(jobId: Int, stageId: Int, kind: String, tasks: Int, status: String, callSite: String)
}
