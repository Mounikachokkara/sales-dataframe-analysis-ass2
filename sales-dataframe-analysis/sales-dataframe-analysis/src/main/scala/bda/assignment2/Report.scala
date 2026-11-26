package bda.assignment2

/** Small helpers that keep the console output readable and consistently formatted. */
object Report {

  private val Width = 100

  def banner(title: String): Unit = {
    println()
    println("=" * Width)
    println(centre(title))
    println("=" * Width)
  }

  def section(title: String): Unit = {
    println()
    println("#" * Width)
    println(s"#  $title")
    println("#" * Width)
  }

  def subSection(title: String): Unit = {
    println()
    println(s"--- $title " + "-" * math.max(0, Width - title.length - 5))
  }

  def note(text: String): Unit = wrap(text, "  > ").foreach(println)

  def bullet(text: String): Unit = item("*", text)

  /** A list item with a hanging indent, e.g. item("3.", "...") or item("*", "..."). */
  def item(marker: String, text: String): Unit =
    wrap(text, s"  $marker ", " " * (marker.length + 3)).foreach(println)

  def keyValue(pairs: (String, Any)*): Unit = {
    val w = pairs.map(_._1.length).max
    pairs.foreach { case (k, v) => println(s"  ${k.padTo(w, ' ')} : $v") }
  }

  /** Prints an aligned ASCII table. Columns listed in `rightAlign` are right-justified (numbers). */
  def table(headers: Seq[String], rows: Seq[Seq[Any]], rightAlign: Set[Int] = Set.empty): Unit = {
    val cells  = rows.map(_.map(v => String.valueOf(v)))
    val widths = headers.indices.map(i => (headers(i).length +: cells.map(_(i).length)).max)
    val rule   = widths.map(w => "-" * (w + 2)).mkString("  +", "+", "+")
    def fmt(r: Seq[String]): String = r.zipWithIndex.map { case (v, i) =>
      val pad = " " * (widths(i) - v.length)
      if (rightAlign.contains(i)) s" $pad$v " else s" $v$pad "
    }.mkString("  |", "|", "|")
    println(rule)
    println(fmt(headers))
    println(rule)
    cells.foreach(r => println(fmt(r)))
    println(rule)
  }

  def marks(m: Double): String = f"$m%.2f"

  private def centre(s: String): String = " " * math.max(0, (Width - s.length) / 2) + s

  /** Word-wraps `text` to the page width; first line gets `first` as prefix, the rest get `rest`. */
  private def wrap(text: String, first: String, rest: String = "    "): Seq[String] = {
    val out    = scala.collection.mutable.ArrayBuffer.empty[String]
    var prefix = first
    val line   = new StringBuilder
    text.split("\\s+").filter(_.nonEmpty).foreach { w =>
      if (line.nonEmpty && prefix.length + line.length + 1 + w.length > Width) {
        out += prefix + line.toString
        prefix = rest
        line.clear()
      }
      if (line.nonEmpty) line.append(' ')
      line.append(w)
    }
    if (line.nonEmpty) out += prefix + line.toString
    out
  }
}
