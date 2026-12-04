package com.prioq.prioq;

import java.util.Map;

public interface TaskHandler {
    String name();

    String execute(Map<String, String> payload) throws Exception;
}
