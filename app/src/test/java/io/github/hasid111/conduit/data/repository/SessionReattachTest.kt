package io.github.hasid111.conduit.data.repository

import org.junit.Assert.assertEquals
import org.junit.Test

class SessionReattachTest {
    @Test
    fun visibleChatIsReattached() {
        assertEquals(listOf("a"), sessionsToReattach(setOf("a", "b"), setOf("a"), null))
    }

    @Test
    fun runningTurnIsReattachedEvenWhenNotVisible() {
        assertEquals(listOf("b"), sessionsToReattach(setOf("a", "b"), emptySet(), "b"))
    }

    @Test
    fun runningSessionGoesLastAndIsNotDuplicated() {
        assertEquals(listOf("a", "c", "b"), sessionsToReattach(setOf("a", "b", "c"), setOf("a", "b", "c"), "b"))
    }

    @Test
    fun nothingOpenedMeansNothingToDo() {
        assertEquals(emptyList<String>(), sessionsToReattach(emptySet(), setOf("x"), "x"))
    }

    @Test
    fun closedChatsAreNotResumed() {
        assertEquals(emptyList<String>(), sessionsToReattach(setOf("old"), setOf("new"), null))
    }
}
