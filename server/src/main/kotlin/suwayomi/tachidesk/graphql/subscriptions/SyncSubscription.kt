package suwayomi.tachidesk.graphql.subscriptions

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.filterNotNull
import suwayomi.tachidesk.global.impl.sync.SyncManager
import suwayomi.tachidesk.global.impl.sync.SyncProgress
import suwayomi.tachidesk.graphql.directives.RequireAuth
import suwayomi.tachidesk.graphql.types.SyncStatus
import suwayomi.tachidesk.graphql.types.toStatus

class SyncSubscription {
    @RequireAuth
    fun syncStatusChanged(
        @GraphQLIgnore
        userId: Int,
    ): Flow<SyncStatus> =
        combine(SyncManager.lastSyncState(userId).filterNotNull(), SyncProgress.flow(userId)) { state, progress ->
            state.toStatus(progress)
        }
}
