package project

package project

trait Mergeable[A] extends Serializable {
    def merge(other: A): A
}

object Mergeable {
    def merge[A <: Mergeable[A]](a: A, b: A): A =
        a.merge(b)
}