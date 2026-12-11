package com.gurinder.llgate.service;

public class RunTimedOutException extends RuntimeException {
    private final boolean modelStopped;

    public RunTimedOutException(String model, int seconds, boolean modelStopped) {
        super("Model '" + model + "' went over the " + seconds + "s time limit and was stopped"
                + (modelStopped ? "." : " (but Ollama still lists it as loaded)."));
        this.modelStopped = modelStopped;
    }

    public boolean modelStopped() { return modelStopped; }
}
