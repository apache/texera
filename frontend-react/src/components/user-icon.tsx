/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { Avatar, AvatarFallback, AvatarImage } from "@/components/ui/avatar";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { loadPage } from "@/lib/page-load";
import { type Session, signOut } from "@/lib/session";

/** The signed-in user's avatar in the top bar, with a menu to sign out, as Angular's UserIconComponent. */
export function UserIcon({ session }: { session: Session }) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        aria-label={session.name}
        className="rounded-full">
        <Avatar>
          {/* The picture comes from the identity provider, which Angular asks without a referrer too. */}
          {session.avatar && (
            <AvatarImage
              src={session.avatar}
              alt=""
              referrerPolicy="no-referrer"
            />
          )}
          <AvatarFallback className="text-xs">{abbreviate(session.name)}</AvatarFallback>
        </Avatar>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuItem onClick={signOutAndLeave}>Sign Out</DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** What the avatar shows without a picture: the first five characters of the name, as Angular's UserAvatarComponent. */
function abbreviate(name: string): string {
  return name.slice(0, 5);
}

/** Signs out as Angular's UserIconComponent does: removes the token and the forum's cookie, then opens About. */
function signOutAndLeave(): void {
  signOut();
  document.cookie = "flarum_remember=; expires=Thu, 01 Jan 1970 00:00:00 UTC; path=/;";
  loadPage("/about");
}
